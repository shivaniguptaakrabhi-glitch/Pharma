"""Exhaustive tests for hybrid ABDM live fallback across search, SCTID detail, nomenclature, and OAuth token reuse."""

from __future__ import annotations

import httpx
import pytest

from pharma_core.abdm_client import AbdmHybridClient
from pharma_core.cache import RedisCacheManager
from pharma_core.context import RequestContext, load_core_config
from pharma_core.engine import MedicineIntelligenceEngine
from pharma_core.errors import NotFoundError
from tests.fakes import FakeRedis, TENANT_A, USER_A


class _HybridStubRepo:
    def __init__(self) -> None:
        self.search_calls = 0
        self.detail_calls = 0

    def get_auth_entitlement_snapshot(self, *, tenant_id: str, user_subject: str) -> dict:
        return {
            "active": True,
            "tenant_id": tenant_id,
            "user_subject": user_subject,
            "member_classifications": ["public_catalog"],
            "api_freshness_ttl_hours": 12,
            "candidate_matching_policy": "strict_clinical_drug",
            "show_unverified_crosswalks": False,
            "entitled_sources": [],
            "expiry_timestamps": [],
        }

    def search_medicines(self, **kwargs):
        self.search_calls += 1
        return {
            "items": [],
            "parsed_query": {"name_text": kwargs.get("q")},
            "limit": kwargs["limit"],
            "offset": kwargs["offset"],
            "has_more": False,
            "next_cursor_parts": None,
        }

    def get_medicine_detail(self, **_kwargs):
        self.detail_calls += 1
        return None

    def get_nomenclature_mapping(self, **_kwargs):
        return {
            "presentation_id": "pres-unmapped",
            "clinical_drug": {
                "clinical_drug_id": "cd-unmapped",
                "abdm_generic_sctid": None,
                "canonical_name": "Meropenem 1 g Injection",
                "dosage_form": "Injection",
            },
            "crosswalks": [],
            "abdm_nomenclature_candidates": [],
        }


def test_abdm_auto_fallback_token_reuse_opt_out_and_detail_sctid() -> None:
    http_calls: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        http_calls.append(f"{request.method} {request.url.path} {request.url.query.decode()}")
        if request.url.path == "/auth":
            return httpx.Response(200, json={"accessToken": "tok-abc", "expiresIn": 300})
        if request.url.path == "/search":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "conceptId": "372665008777888999",
                            "preferredTerm": "Meropenem 1 g Injection",
                            "dosageForm": "Injection",
                            "score": 0.96,
                        }
                    ]
                },
            )
        return httpx.Response(404)

    cfg = load_core_config(
        {
            "ABDM_API_ENABLED": "true",
            "ABDM_AUTH_URL": "https://abdm.test/auth",
            "ABDM_DRUG_SEARCH_URL": "https://abdm.test/search",
            "ABDM_CLIENT_ID": "id1",
            "ABDM_CLIENT_SECRET": "sec1",
            "ABDM_CM_ID": "sbx",
            "REDIS_URL": "redis://localhost:6379/0",
        }
    )
    redis_double = FakeRedis()
    cache = RedisCacheManager(redis_double)
    abdm = AbdmHybridClient(cfg, cache, http_client=httpx.Client(transport=httpx.MockTransport(_handler)))
    repo = _HybridStubRepo()
    engine = MedicineIntelligenceEngine(repo, cache, config=cfg, abdm_client=abdm)  # type: ignore[arg-type]
    ctx = RequestContext(tenant_id=TENANT_A, user_subject=USER_A, role="reader")

    # 1. Unrestricted search (sources=None, include_abdm_live=None) auto-falls back when local DB returns empty!
    r_auto, _ = engine.search_medicines(ctx, q="Meropenem")
    assert r_auto["abdm_hybrid"]["status"] == "ok"
    assert r_auto["items"][0]["abdm_generic_sctid"] == "372665008777888999"
    assert len([c for c in http_calls if c.startswith("POST /auth")]) == 1

    # 2. Explicit opt-out include_abdm_live=False skips ABDM live call completely
    r_opt_out, _ = engine.search_medicines(ctx, q="Meropenem", include_abdm_live=False)
    assert r_opt_out["abdm_hybrid"]["live_queried"] is False
    assert r_opt_out["items"] == []

    # 3. sources=['abdm_live'] skips local PG repository query and reuses cached OAuth2 token!
    calls_before_repo = repo.search_calls
    r_live_only, _ = engine.search_medicines(ctx, q="Meropenem 1g", sources=["abdm_live"])
    assert repo.search_calls == calls_before_repo
    assert r_live_only["abdm_hybrid"]["status"] == "ok"
    assert len([c for c in http_calls if c.startswith("POST /auth")]) == 1  # Token reused from Redis!

    # 4. Detail lookup by numeric 18-digit SCTID falls back to ABDM live when absent locally
    det, _ = engine.get_medicine_profile(ctx, identifier="372665008777888999")
    assert det["live_fallback"] is True
    assert det["abdm_generic_sctid"] == "372665008777888999"

    # Opt-out on detail raises 404 NotFoundError
    with pytest.raises(NotFoundError):
        engine.get_medicine_profile(ctx, identifier="372665008777888999", include_abdm_live=False)

    # 5. Nomenclature mapping with include_abdm_live=True falls back to ABDM live when local is unmapped
    nom, _ = engine.map_nomenclature(ctx, identifier="pres-unmapped", include_abdm_live=True)
    assert nom["mapping_status"] == "live_suggested"
    assert nom["abdm_live_status"] == "ok"
    assert nom["abdm_live_suggestions"][0]["abdm_generic_sctid"] == "372665008777888999"


def test_abdm_401_token_refresh_enrichment_endpoints_and_writeback_persistence() -> None:
    from pharma_core.abdm_persistence import AbdmLivePersister

    auth_calls = 0
    search_pages: list[str] = []
    executed_sql: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal auth_calls
        if request.url.path == "/auth":
            auth_calls += 1
            return httpx.Response(200, json={"accessToken": f"tok-{auth_calls}", "expiresIn": 300})
        if request.url.path == "/search":
            if request.headers.get("Authorization") == "Bearer tok-1":
                return httpx.Response(401, json={"error": "expired"})
            search_pages.append(request.url.query.decode())
            return httpx.Response(
                200,
                json={
                    "drugDetails": [
                        {
                            "brandIdentifier": "1264841000189100",
                            "brandName": "Paracetamol 500 mg tablet",
                            "genericIdentifier": "322236009",
                            "genericName": "Acetaminophen 500 mg oral tablet",
                            "substanceIdentifier": ["387517004"],
                            "substanceName": ["Acetaminophen"],
                            "supplierIdentifier": "1101251000189100",
                            "supplierName": "Adcco Limited",
                        }
                    ]
                },
            )
        if request.url.path == "/brand/1264841000189100":
            return httpx.Response(
                200,
                json={
                    "brand": {"identifier": "1264841000189100", "name": "Paracetamol 500 mg tablet", "licenseStatus": "ACTIVE"},
                    "generic": {
                        "identifier": "322236009",
                        "name": "Acetaminophen 500 mg oral tablet",
                        "indication": "Pain relief and fever",
                        "contraIndication": "Hypersensitivity to acetaminophen",
                    },
                    "routeOfAdministrations": [{"name": "Oral route"}],
                    "doseForm": "Oral tablet",
                    "alternateDrugs": [{"brandIdentifier": "1282391000189100", "brandName": "37 C 500 mg"}],
                },
            )
        if request.url.path == "/substances/387517004":
            return httpx.Response(200, json={"substanceIdentifier": "387517004", "substanceName": "Acetaminophen"})
        if request.url.path == "/suppliers/1101251000189100":
            return httpx.Response(200, json={"supplierDetails": {"identifier": "1101251000189100", "name": "Adcco Limited"}})
        return httpx.Response(404)

    class _WriterCur:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, sql_text, params=None):
            executed_sql.append(sql_text)

        def fetchone(self):
            return None

    class _WriterConn:
        def __init__(self):
            self.committed = False

        def cursor(self):
            return _WriterCur()

        def commit(self):
            self.committed = True

        def close(self):
            pass

    writer_conns: list[_WriterConn] = []

    def _conn_factory():
        c = _WriterConn()
        writer_conns.append(c)
        return c

    cfg = load_core_config(
        {
            "ABDM_API_ENABLED": "true",
            "ABDM_AUTH_URL": "https://abdm.test/auth",
            "ABDM_DRUG_SEARCH_URL": "https://abdm.test/search",
            "ABDM_CLIENT_ID": "id1",
            "ABDM_CLIENT_SECRET": "sec1",
            "REDIS_URL": "redis://localhost:6379/0",
        }
    )
    redis_double = FakeRedis()
    cache = RedisCacheManager(redis_double)
    abdm = AbdmHybridClient(cfg, cache, http_client=httpx.Client(transport=httpx.MockTransport(_handler)))
    persister = AbdmLivePersister(conn_factory=_conn_factory, gold_schema="gold", auto_approve=False)
    repo = _HybridStubRepo()
    engine = MedicineIntelligenceEngine(repo, cache, config=cfg, abdm_client=abdm, abdm_persister=persister)  # type: ignore[arg-type]
    ctx = RequestContext(tenant_id=TENANT_A, user_subject=USER_A, role="reader")

    # Test 401 refresh + detail enrichment + write-back persistence + page forwarding
    epoch_before = cache.get_epochs(TENANT_A)[0]
    res, _ = engine.search_medicines(ctx, q="Paracetamol", sources=["abdm_live"], limit=10, offset=20)
    assert auth_calls == 2  # tok-1 got 401, refreshed to tok-2
    assert "page=2" in search_pages[0]
    item = res["items"][0]
    assert item["dosage_form"] == "Oral tablet"
    assert item["routes"] == ["Oral route"]
    assert item["license_status"] == "ACTIVE"
    assert item["indication"] == "Pain relief and fever"
    assert item["persisted_to_gold"] is True
    assert item["persisted_verification_status"] == "pending_review"
    assert res["abdm_hybrid"]["persisted_count"] == 1
    assert writer_conns[0].committed is True
    assert cache.get_epochs(TENANT_A)[0] > epoch_before
    assert any("INSERT INTO gold.presentations" in s for s in executed_sql)
    assert any("INSERT INTO gold.canonical_crosswalk" in s for s in executed_sql)
    assert abdm.get_substance("387517004")["substanceName"] == "Acetaminophen"
    assert abdm.get_supplier("1101251000189100")["supplierDetails"]["name"] == "Adcco Limited"


def test_abdm_transient_unavailable_never_negative_caches_detail_or_nomenclature() -> None:
    calls = 0

    def _flaky_handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        if request.url.path == "/auth":
            return httpx.Response(200, json={"accessToken": "tok-1", "expiresIn": 300})
        calls += 1
        if calls <= 1:
            return httpx.Response(503)
        return httpx.Response(
            200,
            json={
                "generic": {"identifier": "322236009", "name": "Acetaminophen 500 mg oral tablet"},
                "doseForm": "Oral tablet",
            },
        )

    cfg = load_core_config(
        {
            "ABDM_API_ENABLED": "true",
            "ABDM_AUTH_URL": "https://abdm.test/auth",
            "ABDM_DRUG_SEARCH_URL": "https://abdm.test/search",
            "ABDM_CLIENT_ID": "id1",
            "ABDM_CLIENT_SECRET": "sec1",
            "REDIS_URL": "redis://localhost:6379/0",
        }
    )
    cache = RedisCacheManager(FakeRedis())
    abdm = AbdmHybridClient(cfg, cache, http_client=httpx.Client(transport=httpx.MockTransport(_flaky_handler)))
    repo = _HybridStubRepo()
    engine = MedicineIntelligenceEngine(repo, cache, config=cfg, abdm_client=abdm)  # type: ignore[arg-type]
    ctx = RequestContext(tenant_id=TENANT_A, user_subject=USER_A, role="reader")

    # 1st attempt sees 503 -> raises NotFoundError without negative-caching 404 in Redis
    with pytest.raises(NotFoundError):
        engine.get_medicine_profile(ctx, identifier="322236009")

    # 2nd attempt (once ABDM recovers) succeeds instead of hitting a stale cached 404
    det, status = engine.get_medicine_profile(ctx, identifier="322236009")
    assert status == "MISS"
    assert det["abdm_generic_sctid"] == "322236009"


def test_abdm_live_fallback_respects_search_filters() -> None:
    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/search":
            return httpx.Response(
                200,
                json={
                    "drugDetails": [
                        {
                            "genericIdentifier": "322236009",
                            "genericName": "Acetaminophen 500 mg oral tablet",
                            "doseForm": "Oral tablet",
                        },
                        {
                            "genericIdentifier": "322236010",
                            "genericName": "Acetaminophen 125 mg/5 ml oral syrup",
                            "doseForm": "Oral syrup",
                        },
                    ]
                },
            )
        return httpx.Response(404)

    cfg = load_core_config(
        {
            "ABDM_API_ENABLED": "true",
            "ABDM_DRUG_SEARCH_URL": "https://abdm.test/search",
            "ABDM_API_KEY": "key-1",
        }
    )
    cache = RedisCacheManager(None)
    abdm = AbdmHybridClient(cfg, cache, http_client=httpx.Client(transport=httpx.MockTransport(_handler)))
    repo = _HybridStubRepo()
    engine = MedicineIntelligenceEngine(repo, cache, config=cfg, abdm_client=abdm)  # type: ignore[arg-type]
    ctx = RequestContext(tenant_id=TENANT_A, user_subject=USER_A, role="reader")

    # 1. Availability filter cannot be satisfied by ABDM registry data -> excluded from items
    res_avail, _ = engine.search_medicines(ctx, q="Acetaminophen", availability_status="in_stock")
    assert res_avail["items"] == []
    assert res_avail["abdm_hybrid"]["filter_mismatch_reason"] == "availability_unverified_in_abdm_live"
    assert len(res_avail["abdm_hybrid"]["unverified_candidates"]) == 2

    # 2. Dosage form filter keeps only matching form ("syrup") and puts tablet into unverified_candidates
    res_form, _ = engine.search_medicines(ctx, q="Acetaminophen", dosage_form="syrup")
    assert len(res_form["items"]) == 1
    assert res_form["items"][0]["dosage_form"] == "Oral syrup"
    assert len(res_form["abdm_hybrid"]["unverified_candidates"]) == 1
