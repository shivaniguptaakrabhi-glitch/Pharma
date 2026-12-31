"""Tests proving Redis caching, O(1) epoch invalidation, TTL clamping, fail-safe PG fallback, and tenant isolation."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import pytest

from app.cache import RedisCacheManager, RedisCircuitBreaker, compute_entitlement_fingerprint, compute_safe_ttl
from app.rate_limit import RateLimiter
from app.errors import NotFoundError, PermissionDeniedError
from app.service import PharmaRestService
from app.validators.discovery import CacheInvalidateInput, HospitalFormularyInput
from app.validators.medicine import MedicineIdentifierInput, SearchMedicinesInput
from tests.fakes import FakeGoldV2Repository, FakeRedis, PRES_1, TENANT_A, TENANT_B, USER_A, USER_B


def test_cache_hit_miss_and_o1_epoch_invalidation() -> None:
    redis_double = FakeRedis()
    repo = FakeGoldV2Repository()
    cache = RedisCacheManager(redis_double, default_ttl_sec=300)
    svc = PharmaRestService(repo, cache)  # type: ignore[arg-type]

    req = SearchMedicinesInput(q="Dolo")
    res1, status1 = svc.search_medicines(tenant_id=TENANT_A, user_subject=USER_A, req=req)
    assert status1 == "MISS"
    assert len(res1["items"]) == 1
    db_searches_before = [c for c in repo.calls if c[0] == "search_medicines"]
    assert len(db_searches_before) == 1

    res2, status2 = svc.search_medicines(tenant_id=TENANT_A, user_subject=USER_A, req=req)
    assert status2 == "HIT"
    assert res2 == res1
    assert len([c for c in repo.calls if c[0] == "search_medicines"]) == 1

    inv = svc.invalidate_cache(
        tenant_id=TENANT_A,
        user_subject=USER_A,
        req=CacheInvalidateInput(scope="catalog"),
    )
    assert inv["invalidated"] is True
    assert inv["new_epoch"] == 1

    _, status3 = svc.search_medicines(tenant_id=TENANT_A, user_subject=USER_A, req=req)
    assert status3 == "MISS"
    assert len([c for c in repo.calls if c[0] == "search_medicines"]) == 2


def test_cross_tenant_and_entitlement_isolation_in_cache() -> None:
    redis_double = FakeRedis()
    repo = FakeGoldV2Repository()
    cache = RedisCacheManager(redis_double, default_ttl_sec=300)
    svc = PharmaRestService(repo, cache)  # type: ignore[arg-type]

    # Tenant A sees 1mg commercial pricing; Tenant B only sees ABDM clinical info (mrp = None).
    res_a, st_a = svc.get_medicine_detail(
        tenant_id=TENANT_A,
        user_subject=USER_A,
        req=MedicineIdentifierInput(identifier=PRES_1),
    )
    res_b, st_b = svc.get_medicine_detail(
        tenant_id=TENANT_B,
        user_subject=USER_B,
        req=MedicineIdentifierInput(identifier=PRES_1),
    )
    assert st_a == "MISS"
    assert st_b == "MISS"
    assert res_a["mrp"] == "33.60"
    assert res_b["mrp"] is None

    # Tenant B's subsequent hit MUST still have mrp=None and NEVER read Tenant A's entry.
    res_b_hit, st_b_hit = svc.get_medicine_detail(
        tenant_id=TENANT_B,
        user_subject=USER_B,
        req=MedicineIdentifierInput(identifier=PRES_1),
    )
    assert st_b_hit == "HIT"
    assert res_b_hit["mrp"] is None

    # Hospital formulary strictly isolated across tenants + invalidated per tenant only.
    fa, _ = svc.list_hospital_formulary(tenant_id=TENANT_A, user_subject=USER_A, req=HospitalFormularyInput())
    fb, _ = svc.list_hospital_formulary(tenant_id=TENANT_B, user_subject=USER_B, req=HospitalFormularyInput())
    assert fa["items"][0]["tenant_id"] == TENANT_A
    assert fb["items"][0]["tenant_id"] == TENANT_B

    svc.invalidate_cache(
        tenant_id=TENANT_A,
        user_subject=USER_A,
        req=CacheInvalidateInput(scope="tenant", target_id=TENANT_A),
    )
    _, st_a_after = svc.list_hospital_formulary(tenant_id=TENANT_A, user_subject=USER_A, req=HospitalFormularyInput())
    _, st_b_after = svc.list_hospital_formulary(tenant_id=TENANT_B, user_subject=USER_B, req=HospitalFormularyInput())
    assert st_a_after == "MISS"
    assert st_b_after == "HIT"


def test_different_user_classifications_produce_distinct_fingerprints() -> None:
    repo = FakeGoldV2Repository()
    snap_full = repo.snapshots[(TENANT_A, USER_A)]
    snap_restricted = dict(snap_full)
    snap_restricted["member_classifications"] = ["clinical"]
    assert compute_entitlement_fingerprint(snap_full) != compute_entitlement_fingerprint(snap_restricted)


def test_ttl_clamping_and_expired_entitlement_fail_closed() -> None:
    now = datetime(2026, 12, 28, 10, 0, 0, tzinfo=timezone.utc)
    clamped = compute_safe_ttl(
        600,
        tenant_ttl_hours=1,
        iso_expiries=[(now + timedelta(seconds=45)).isoformat()],
        now_fn=lambda: now,
    )
    assert clamped == 45

    expired = compute_safe_ttl(
        600,
        iso_expiries=[(now - timedelta(seconds=1)).isoformat()],
        now_fn=lambda: now,
    )
    assert expired == 0

    redis_double = FakeRedis()
    repo = FakeGoldV2Repository()
    cache = RedisCacheManager(redis_double, default_ttl_sec=300)
    svc = PharmaRestService(repo, cache)  # type: ignore[arg-type]

    # Inactive or unknown membership fails closed.
    with pytest.raises(PermissionDeniedError):
        svc.get_stats(tenant_id=TENANT_A, user_subject="unknown@evil.org")


def test_negative_cache_and_redis_outage_fallback() -> None:
    redis_double = FakeRedis()
    repo = FakeGoldV2Repository()
    cache = RedisCacheManager(redis_double, default_ttl_sec=300, negative_ttl_sec=60)
    svc = PharmaRestService(repo, cache)  # type: ignore[arg-type]

    with pytest.raises(NotFoundError):
        svc.get_medicine_detail(tenant_id=TENANT_A, user_subject=USER_A, req=MedicineIdentifierInput(identifier="missing-id"))
    assert len([c for c in repo.calls if c[0] == "get_medicine_detail"]) == 1

    # Negative cache prevents repeated DB queries for nonexistent ID.
    with pytest.raises(NotFoundError):
        svc.get_medicine_detail(tenant_id=TENANT_A, user_subject=USER_A, req=MedicineIdentifierInput(identifier="missing-id"))
    assert len([c for c in repo.calls if c[0] == "get_medicine_detail"]) == 1

    # Redis crash degrades gracefully to PostgreSQL without failing user requests.
    redis_double.fail_mode = True
    res_deg, st_deg = svc.search_medicines(tenant_id=TENANT_A, user_subject=USER_A, req=SearchMedicinesInput())
    assert st_deg == "DEGRADED"
    assert len(res_deg["items"]) == 1

    # Disabled Redis (client=None) reports BYPASS cleanly.
    svc_no_redis = PharmaRestService(repo, RedisCacheManager(None))  # type: ignore[arg-type]
    _, st_bypass = svc_no_redis.search_medicines(tenant_id=TENANT_A, user_subject=USER_A, req=SearchMedicinesInput())
    assert st_bypass == "BYPASS"


def test_redis_circuit_breaker_short_circuits_outages_and_recovers_via_ping_or_cooldown() -> None:
    now = [100.0]

    class _CountingRedis(FakeRedis):
        def __init__(self) -> None:
            super().__init__()
            self.ops = 0

        def eval(self, *_args):
            self.ops += 1
            return super().eval(*_args)

        def mget(self, *keys):
            self.ops += 1
            return super().mget(*keys)

        def get(self, key: str):
            self.ops += 1
            return super().get(key)

        def ping(self) -> bool:
            self.ops += 1
            if self.fail_mode:
                from redis.exceptions import ConnectionError as RedisConnError
                raise RedisConnError("simulated outage")
            return True

    rc = _CountingRedis()
    breaker = RedisCircuitBreaker(cooldown_sec=15.0, now_fn=lambda: now[0])
    cache = RedisCacheManager(rc, default_ttl_sec=300, circuit_breaker=breaker)
    limiter = RateLimiter(100, 60_000, redis_client=rc, circuit_breaker=breaker)
    repo = FakeGoldV2Repository()
    svc = PharmaRestService(repo, cache)  # type: ignore[arg-type]

    # Simulate outage: first call in RateLimiter trips shared breaker; subsequent cache calls do ZERO Redis ops.
    rc.fail_mode = True
    limiter.check_or_raise("t:a")
    ops_after_trip = rc.ops
    assert breaker.is_open is True

    _, st_deg1 = svc.get_stats(tenant_id=TENANT_A, user_subject=USER_A)
    _, st_deg2 = svc.search_medicines(tenant_id=TENANT_A, user_subject=USER_A, req=SearchMedicinesInput())
    assert st_deg1 == "DEGRADED"
    assert st_deg2 == "DEGRADED"
    assert rc.ops == ops_after_trip  # Zero extra Redis round-trips during cooldown!

    # Readiness ping ALWAYS probes Redis directly even when breaker is open.
    ok_down, err_down = cache.ping()
    assert ok_down is False and err_down is not None
    assert rc.ops == ops_after_trip + 1

    # When Redis recovers, ping() closes the circuit immediately without waiting for cooldown.
    rc.fail_mode = False
    ok_up, err_up = cache.ping()
    assert ok_up is True and err_up is None
    assert breaker.is_open is False

    _, st_miss = svc.get_stats(tenant_id=TENANT_A, user_subject=USER_A)
    _, st_hit = svc.get_stats(tenant_id=TENANT_A, user_subject=USER_A)
    assert st_miss == "MISS"
    assert st_hit == "HIT"

    # Also verify automatic half-open probe after cooldown expiry (and only 1 concurrent probe admits).
    rc.fail_mode = True
    limiter.check_or_raise("t:a")
    assert breaker.is_open is True
    now[0] += 16.0
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=8) as pool:
        admitted = list(pool.map(lambda _i: breaker.allow_request(), range(8)))
    assert sum(1 for a in admitted if a) == 1

    rc.fail_mode = False
    now[0] += 16.0
    _, st_rec = svc.get_stats(tenant_id=TENANT_A, user_subject=USER_A)
    assert st_rec in {"MISS", "HIT"}
    assert breaker.is_open is False

    # Corrupt JSON entry does NOT trip circuit breaker; heals cleanly on reload as MISS -> HIT.
    rc.set("pharma:v2:resp:corrupt", "{bad-json")
    assert cache.get_cached_json("pharma:v2:resp:corrupt").status == "MISS"
    assert breaker.is_open is False

    # Stale in-flight failure from before ping() recovery MUST NOT re-open the healthy breaker.
    stale_epoch = breaker.acquire_attempt()
    assert stale_epoch is not None
    rc.fail_mode = False
    assert cache.ping() == (True, None)
    assert breaker.record_failure(expected_epoch=stale_epoch) is False
    assert breaker.is_open is False
