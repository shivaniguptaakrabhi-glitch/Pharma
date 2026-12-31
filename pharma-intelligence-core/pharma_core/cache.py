"""Tenant- and entitlement-safe Redis cache manager with O(1) epoch invalidation and fail-safe fallback."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import logging
import threading
import time
from typing import Any, Callable
import uuid
import weakref

from redis.exceptions import RedisError

from pharma_core.normalization import to_json_safe

logger = logging.getLogger(__name__)

_LUA_RELEASE_LOCK = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""


@dataclass(frozen=True)
class CacheResult:
    value: Any | None
    status: str  # "HIT" | "MISS" | "BYPASS" | "DEGRADED"


class RedisCircuitBreaker:
    """Thread-safe short-lived circuit breaker shared across Redis cache and rate limiter."""

    def __init__(self, cooldown_sec: float = 15.0, *, now_fn: Callable[[], float] | None = None) -> None:
        self.cooldown_sec = max(0.0, float(cooldown_sec))
        self._now = now_fn or time.monotonic
        self._lock = threading.Lock()
        self._open_until: float = 0.0
        self._epoch: int = 0

    @property
    def is_open(self) -> bool:
        if self.cooldown_sec <= 0.0:
            return False
        with self._lock:
            return self._now() < self._open_until

    @property
    def epoch(self) -> int:
        with self._lock:
            return self._epoch

    def acquire_attempt(self) -> int | None:
        """Return an attempt epoch if Redis may be called, or None when circuit is open."""
        if self.cooldown_sec <= 0.0:
            with self._lock:
                return self._epoch
        with self._lock:
            if self._open_until <= 0.0:
                return self._epoch
            now = self._now()
            if now < self._open_until:
                return None
            # Cooldown expired: admit exactly one half-open probe while holding concurrent callers in fast-fail.
            self._open_until = now + self.cooldown_sec
            self._epoch += 1
            return self._epoch

    def allow_request(self) -> bool:
        return self.acquire_attempt() is not None

    def record_success(self) -> bool:
        with self._lock:
            was_open = self._open_until > 0.0
            self._open_until = 0.0
            self._epoch += 1
            return was_open

    def record_failure(self, *, expected_epoch: int | None = None) -> bool:
        with self._lock:
            if expected_epoch is not None and expected_epoch != self._epoch:
                return False
            if self.cooldown_sec <= 0.0:
                return True
            now = self._now()
            newly_opened = self._open_until <= 0.0 or now >= self._open_until
            self._open_until = now + self.cooldown_sec
            self._epoch += 1
            return newly_opened


_CLIENT_BREAKERS: weakref.WeakKeyDictionary[Any, RedisCircuitBreaker] = weakref.WeakKeyDictionary()
_CLIENT_BREAKERS_LOCK = threading.Lock()


def get_shared_redis_circuit_breaker(redis_client: Any, cooldown_sec: float = 15.0) -> RedisCircuitBreaker:
    """Return a shared circuit breaker per Redis client instance so failures short-circuit across components."""
    if redis_client is None:
        return RedisCircuitBreaker(cooldown_sec)
    try:
        with _CLIENT_BREAKERS_LOCK:
            breaker = _CLIENT_BREAKERS.get(redis_client)
            if breaker is None:
                breaker = RedisCircuitBreaker(cooldown_sec)
                _CLIENT_BREAKERS[redis_client] = breaker
            return breaker
    except TypeError:
        return RedisCircuitBreaker(cooldown_sec)


def _stable_hash(payload: Any) -> str:
    encoded = json.dumps(to_json_safe(payload), sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()[:24]


def compute_entitlement_fingerprint(snapshot: dict[str, Any]) -> str:
    """Compute deterministic hash of active user classifications, policy flags, and entitled sources."""
    canon = {
        "member_cls": sorted(snapshot.get("member_classifications") or []),
        "show_unverified": bool(snapshot.get("show_unverified_crosswalks", False)),
        "cand_policy": str(snapshot.get("candidate_matching_policy") or "strict_clinical_drug"),
        "sources": sorted(
            (
                str(src.get("source_id")),
                tuple(sorted(src.get("allowed_classifications") or [])),
                bool(src.get("clinical_display_allowed", True)),
                bool(src.get("commercial_display_allowed", True)),
            )
            for src in (snapshot.get("entitled_sources") or [])
        ),
    }
    return _stable_hash(canon)


def compute_safe_ttl(
    default_ttl_sec: int,
    *,
    tenant_ttl_hours: int | None = None,
    iso_expiries: list[str | None] | None = None,
    now_fn: Callable[[], datetime] | None = None,
) -> int:
    """Clamp Redis TTL to earliest of default, tenant freshness policy, licenses, entitlements, and offers."""
    ttl = max(1, int(default_ttl_sec))
    if tenant_ttl_hours is not None and tenant_ttl_hours > 0:
        ttl = min(ttl, int(tenant_ttl_hours) * 3600)

    if iso_expiries:
        now = (now_fn or (lambda: datetime.now(timezone.utc)))()
        for raw in iso_expiries:
            if not raw:
                continue
            try:
                candidate = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
                if candidate.tzinfo is None:
                    candidate = candidate.replace(tzinfo=timezone.utc)
                remaining = int((candidate - now).total_seconds())
                if remaining <= 0:
                    return 0
                ttl = min(ttl, remaining)
            except ValueError:
                continue
    return max(0, ttl)


class RedisCacheManager:
    """Fail-safe, epoch-versioned Redis cache enforcing strict tenant & entitlement isolation."""

    def __init__(
        self,
        redis_client: Any = None,
        *,
        key_prefix: str = "pharma:v2",
        default_ttl_sec: int = 300,
        auth_snapshot_ttl_sec: int = 30,
        negative_ttl_sec: int = 300,
        circuit_breaker: RedisCircuitBreaker | None = None,
    ) -> None:
        self._redis = redis_client
        self._prefix = key_prefix.rstrip(":")
        self.default_ttl_sec = default_ttl_sec
        self.auth_snapshot_ttl_sec = auth_snapshot_ttl_sec
        self.negative_ttl_sec = negative_ttl_sec
        self._breaker = circuit_breaker or get_shared_redis_circuit_breaker(redis_client)

    @property
    def enabled(self) -> bool:
        return self._redis is not None

    def _record_success(self) -> None:
        if self._breaker.record_success():
            logger.info("Redis circuit breaker closed after successful recovery.")

    def _record_failure(self, context: str, exc: Exception, *, expected_epoch: int | None = None) -> None:
        if self._breaker.record_failure(expected_epoch=expected_epoch):
            logger.warning("Redis %s degraded (opening %.1fs circuit breaker): %s", context, self._breaker.cooldown_sec, exc)

    def ping(self) -> tuple[bool, str | None]:
        """Always probe live Redis for readiness and update circuit breaker state immediately."""
        if self._redis is None:
            return False, "Redis disabled or unconfigured."
        attempt_epoch = self._breaker.epoch
        try:
            ok = bool(self._redis.ping())
            if ok:
                self._record_success()
                return True, None
            self._breaker.record_failure(expected_epoch=attempt_epoch)
            return False, "Redis ping returned false."
        except (RedisError, OSError) as exc:
            self._record_failure("ping", exc, expected_epoch=attempt_epoch)
            return False, str(exc)

    def _epoch_catalog_key(self) -> str:
        return f"{self._prefix}:ver:catalog"

    def _epoch_tenant_key(self, tenant_id: str) -> str:
        return f"{self._prefix}:ver:tenant:{tenant_id}"

    def _epoch_source_key(self, source_id: str) -> str:
        return f"{self._prefix}:ver:source:{source_id}"

    def get_epochs(self, tenant_id: str) -> tuple[int, int] | None:
        """Fetch (catalog_epoch, tenant_epoch). Missing keys start at 0 so first INCR bumps cleanly to 1."""
        if self._redis is None:
            return None
        attempt_epoch = self._breaker.acquire_attempt()
        if attempt_epoch is None:
            return None
        try:
            raw_cat, raw_ten = self._redis.mget(
                self._epoch_catalog_key(),
                self._epoch_tenant_key(tenant_id),
            )
            self._record_success()
            try:
                cat_ep = int(raw_cat) if raw_cat is not None else 0
                ten_ep = int(raw_ten) if raw_ten is not None else 0
            except (ValueError, TypeError) as exc:
                logger.warning("Malformed Redis epoch value encountered (degrading single lookup): %s", exc)
                return None
            return cat_ep, ten_ep
        except (RedisError, OSError) as exc:
            self._record_failure("get_epochs", exc, expected_epoch=attempt_epoch)
            return None

    def bump_catalog_epoch(self) -> int | None:
        if self._redis is None:
            return None
        attempt_epoch = self._breaker.epoch
        try:
            val = int(self._redis.incr(self._epoch_catalog_key()))
            self._record_success()
            return val
        except (RedisError, OSError) as exc:
            self._record_failure("bump_catalog_epoch", exc, expected_epoch=attempt_epoch)
            return None

    def bump_tenant_epoch(self, tenant_id: str) -> int | None:
        if self._redis is None:
            return None
        attempt_epoch = self._breaker.epoch
        try:
            val = int(self._redis.incr(self._epoch_tenant_key(tenant_id)))
            self._record_success()
            return val
        except (RedisError, OSError) as exc:
            self._record_failure("bump_tenant_epoch", exc, expected_epoch=attempt_epoch)
            return None

    def bump_source_epoch(self, source_id: str) -> int | None:
        if self._redis is None:
            return None
        attempt_epoch = self._breaker.epoch
        try:
            val = int(self._redis.incr(self._epoch_source_key(source_id)))
            self._record_success()
            return val
        except (RedisError, OSError) as exc:
            self._record_failure("bump_source_epoch", exc, expected_epoch=attempt_epoch)
            return None

    def _auth_key(self, tenant_id: str, user_subject: str, tenant_epoch: int) -> str:
        sub_hash = hashlib.sha256(user_subject.encode("utf-8")).hexdigest()[:24]
        return f"{self._prefix}:auth:t:{tenant_id}:tv:{tenant_epoch}:u:{sub_hash}"

    def get_auth_snapshot(self, tenant_id: str, user_subject: str) -> dict[str, Any] | None:
        epochs = self.get_epochs(tenant_id)
        if epochs is None or self._redis is None:
            return None
        attempt_epoch = self._breaker.acquire_attempt()
        if attempt_epoch is None:
            return None
        _, ten_ep = epochs
        try:
            raw = self._redis.get(self._auth_key(tenant_id, user_subject, ten_ep))
            self._record_success()
        except (RedisError, OSError) as exc:
            self._record_failure("get_auth_snapshot", exc, expected_epoch=attempt_epoch)
            return None
        if not raw:
            return None
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else None
        except (ValueError, TypeError) as exc:
            logger.warning("Corrupt Redis auth snapshot discarded (fetching fresh from DB): %s", exc)
            return None

    def set_auth_snapshot(self, tenant_id: str, user_subject: str, snapshot: dict[str, Any]) -> None:
        epochs = self.get_epochs(tenant_id)
        if epochs is None or self._redis is None:
            return
        attempt_epoch = self._breaker.acquire_attempt()
        if attempt_epoch is None:
            return
        _, ten_ep = epochs
        ttl = compute_safe_ttl(
            self.auth_snapshot_ttl_sec,
            iso_expiries=snapshot.get("expiry_timestamps"),
        )
        if ttl <= 0:
            return
        try:
            self._redis.setex(
                self._auth_key(tenant_id, user_subject, ten_ep),
                ttl,
                json.dumps(to_json_safe(snapshot), separators=(",", ":")),
            )
            self._record_success()
        except (RedisError, OSError) as exc:
            self._record_failure("set_auth_snapshot", exc, expected_epoch=attempt_epoch)

    def get_raw_value(self, key: str) -> str | None:
        if self._redis is None:
            return None
        attempt_epoch = self._breaker.acquire_attempt()
        if attempt_epoch is None:
            return None
        try:
            val = self._redis.get(f"{self._prefix}:raw:{key}")
            self._record_success()
            return val
        except (RedisError, OSError) as exc:
            self._record_failure("get_raw_value", exc, expected_epoch=attempt_epoch)
            return None

    def set_raw_value(self, key: str, value: str, *, ttl_sec: int) -> bool:
        if self._redis is None or ttl_sec <= 0:
            return False
        attempt_epoch = self._breaker.acquire_attempt()
        if attempt_epoch is None:
            return False
        try:
            self._redis.setex(f"{self._prefix}:raw:{key}", int(ttl_sec), value)
            self._record_success()
            return True
        except (RedisError, OSError) as exc:
            self._record_failure("set_raw_value", exc, expected_epoch=attempt_epoch)
            return False

    def build_scoped_key(
        self,
        *,
        tenant_id: str,
        ent_fingerprint: str,
        catalog_epoch: int,
        tenant_epoch: int,
        endpoint: str,
        params: dict[str, Any],
    ) -> str:
        qhash = _stable_hash(params)
        return (
            f"{self._prefix}:resp:t:{tenant_id}:tv:{tenant_epoch}:cv:{catalog_epoch}"
            f":efp:{ent_fingerprint}:{endpoint}:{qhash}"
        )

    def get_cached_json(self, key: str) -> CacheResult:
        if self._redis is None:
            return CacheResult(None, "BYPASS")
        attempt_epoch = self._breaker.acquire_attempt()
        if attempt_epoch is None:
            return CacheResult(None, "DEGRADED")
        try:
            raw = self._redis.get(key)
            self._record_success()
        except (RedisError, OSError) as exc:
            self._record_failure("get_cached_json", exc, expected_epoch=attempt_epoch)
            return CacheResult(None, "DEGRADED")
        if raw is None:
            return CacheResult(None, "MISS")
        try:
            return CacheResult(json.loads(raw), "HIT")
        except (ValueError, TypeError) as exc:
            logger.warning("Corrupt Redis cached JSON discarded cleanly as MISS: %s", exc)
            return CacheResult(None, "MISS")

    def set_cached_json(self, key: str, value: Any, *, ttl_sec: int) -> bool:
        if self._redis is None or ttl_sec <= 0:
            return False
        attempt_epoch = self._breaker.acquire_attempt()
        if attempt_epoch is None:
            return False
        try:
            self._redis.setex(
                key,
                int(ttl_sec),
                json.dumps(to_json_safe(value), separators=(",", ":")),
            )
            self._record_success()
            return True
        except (RedisError, OSError) as exc:
            self._record_failure("set_cached_json", exc, expected_epoch=attempt_epoch)
            return False

    def acquire_refresh_lock(self, resource_key: str, *, ttl_sec: int = 30) -> str | None:
        """Single-flight distributed lock for live external fallback (e.g., ABDM API)."""
        if self._redis is None:
            return None
        attempt_epoch = self._breaker.acquire_attempt()
        if attempt_epoch is None:
            return None
        token = str(uuid.uuid4())
        lock_key = f"{self._prefix}:lock:{resource_key}"
        try:
            acquired = self._redis.set(lock_key, token, nx=True, ex=max(1, int(ttl_sec)))
            self._record_success()
            return token if acquired else None
        except (RedisError, OSError) as exc:
            self._record_failure("acquire_refresh_lock", exc, expected_epoch=attempt_epoch)
            return None

    def release_refresh_lock(self, resource_key: str, token: str | None) -> None:
        if self._redis is None or not token:
            return
        attempt_epoch = self._breaker.acquire_attempt()
        if attempt_epoch is None:
            return
        lock_key = f"{self._prefix}:lock:{resource_key}"
        try:
            self._redis.eval(_LUA_RELEASE_LOCK, 1, lock_key, token)
            self._record_success()
        except (RedisError, OSError) as exc:
            self._record_failure("release_refresh_lock", exc, expected_epoch=attempt_epoch)
