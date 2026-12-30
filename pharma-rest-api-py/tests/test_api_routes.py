"""End-to-end FastAPI TestClient tests covering REST + Intelligence Core endpoints, ABDM hybrid, headers, and Redis fallback."""

from __future__ import annotations

from fastapi.testclient import TestClient
import httpx

from app.cache import RedisCacheManager
from app.config import load_config
from app.main import create_app
from app.rate_limit import RateLimiter
from pharma_core.abdm_client import AbdmHybridClient
from tests.fakes import FakeGoldV2Repository, FakeRedis, PRES_1, TENANT_A, TENANT_B, USER_A, USER_B


def _build_test_client(*, rate_max: int = 50):
    cfg = load_config(
        {
            "AUTH_REQUIRED": "true",
            "REST_API_KEYS": f"key-a:reader:{TENANT_A}:delegate,key-b:reader:{TENANT_B}:delegate,key-analyst:analyst:{TENANT_A}:delegate,key-admin:admin:{TENANT_A}:delegate",
            "REDIS_ENABLED": "true",
            "REDIS_URL": "redis://localhost:6379/0",
            "RATE_LIMIT_MAX": str(rate_max),
            "RATE_LIMIT_WINDOW_MS": "60000",
            "ABDM_API_ENABLED": "true",
            "ABDM_DRUG_SEARCH_URL": "https://abdm.example.org/v1/drugs/search",
            "ABDM_API_KEY": "abdm-test-key",
        }
    )
    redis_double = FakeRedis()
    repo = FakeGoldV2Repository()
    cache = RedisCacheManager(redis_double, default_ttl_sec=300)
    limiter = RateLimiter(rate_max, 60_000, redis_client=redis_double)

    def _abdm_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "conceptId": "372665008999999999",
                        "preferredTerm": "Azithromycin 500 mg Oral Tablet",
                        "dosageForm": "Tablet",
                        "score": 0.95,
                    }
                ]
            },
        )

    abdm_client = AbdmHybridClient(cfg, cache, http_client=httpx.Client(transport=httpx.MockTransport(_abdm_handler)))
    app = create_app(
        cfg,
        repo=repo,  # type: ignore[arg-type]
        cache=cache,
        rate_limiter=limiter,
        abdm_client=abdm_client,
    )
    return TestClient(app), redis_double, repo


def _headers_a(role: str = "reader") -> dict[str, str]:
    key = {"admin": "key-admin", "analyst": "key-analyst"}.get(role, "key-a")
    return {"X-API-Key": key, "X-User-Subject": USER_A, "X-Request-ID": "req-test-1"}


def _headers_b() -> dict[str, str]:
    return {"X-API-Key": "key-b", "X-User-Subject": USER_B}


def test_health_ready_and_security_headers() -> None:
    client, redis_double, repo = _build_test_client()
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"
    assert r.headers["X-Content-Type-Options"] == "nosniff"
    assert r.headers["X-Frame-Options"] == "DENY"
    assert r.headers["Cache-Control"] == "no-store"

    r_ready = client.get("/ready")
    assert r_ready.status_code == 200
    assert r_ready.json()["redis"]["status"] == "ok"
    assert r_ready.json()["abdm_hybrid_enabled"] is True

    redis_double.fail_mode = True
    r_ready_deg = client.get("/ready")
    assert r_ready_deg.status_code == 200
    assert r_ready_deg.json()["redis"]["status"] == "degraded"

    repo.db_ok = False
    r_ready_down = client.get("/ready")
    assert r_ready_down.status_code == 503


def test_all_medicine_intelligence_discovery_and_hospital_routes() -> None:
    client, redis_double, _ = _build_test_client(rate_max=150)

    assert client.get("/medicines").status_code == 401

    # Search MISS -> HIT with trust_summary + selective sources
    r1 = client.get("/medicines?q=Dolo&sources=hospital,tata_1mg", headers=_headers_a())
    assert r1.status_code == 200
    assert r1.headers["X-Cache"] == "MISS"
    body1 = r1.json()
    assert body1["items"][0]["abdm_generic_sctid"] == "372665008123456789"
    assert body1["items"][0]["trust_summary"]["confidence_score"] >= 0.9
    assert body1["sources_filter"] == ["hospital", "tata_1mg"]
    assert "X-RateLimit-Limit" in r1.headers

    r2 = client.get("/medicines?q=Dolo&sources=hospital,tata_1mg", headers=_headers_a())
    assert r2.status_code == 200
    assert r2.headers["X-Cache"] == "HIT"

    # Hybrid ABDM live fallback when local PG returns empty:
    # (a) explicit sources=abdm
    r_live = client.get("/medicines?q=Azithromycin&sources=abdm", headers=_headers_a())
    assert r_live.status_code == 200
    live_body = r_live.json()
    assert live_body["abdm_hybrid"]["status"] == "ok"
    assert live_body["items"][0]["source_code"] == "abdm_live"

    # (b) default unrestricted query auto-triggers ABDM fallback on local miss
    r_auto_live = client.get("/medicines?q=Azithromycin", headers=_headers_a())
    assert r_auto_live.status_code == 200
    assert r_auto_live.json()["abdm_hybrid"]["status"] == "ok"

    # (c) explicit opt-out include_abdm_live=false stays strictly local offline
    r_no_live = client.get("/medicines?q=Azithromycin&include_abdm_live=false", headers=_headers_a())
    assert r_no_live.status_code == 200
    assert r_no_live.json()["abdm_hybrid"]["live_queried"] is False
    assert r_no_live.json()["items"] == []

    # (d) sources=abdm_live + detail lookup by missing 18-digit ABDM SCTID fallback
    r_live_only = client.get("/medicines?q=Azithromycin&sources=abdm_live", headers=_headers_a())
    assert r_live_only.status_code == 200
    assert r_live_only.json()["items"][0]["source_code"] == "abdm_live"

    r_sctid = client.get("/medicines/372665008999999999", headers=_headers_a())
    assert r_sctid.status_code == 200
    assert r_sctid.json()["live_fallback"] is True

    # (e) Nomenclature live ABDM suggestion when unmapped
    r_nom_live = client.get(f"/medicines/{PRES_1}/nomenclature?include_abdm_live=true", headers=_headers_a())
    assert r_nom_live.status_code == 200

    # Composition search, stats, delta, batch, detail, candidates with policy, nomenclature, child tables
    comp = client.post(
        "/medicines/search-by-composition",
        json={"ingredients": [{"identifier": "paracetamol", "strength_mg": 650}], "sources": ["abdm"]},
        headers=_headers_a(),
    )
    assert comp.status_code == 200
    assert len(comp.json()["items"]) == 1

    comp_conc = client.post(
        "/medicines/search-by-composition",
        json={
            "ingredients": [
                {
                    "identifier": "paracetamol",
                    "strength_value": 125,
                    "strength_unit": "mg",
                    "denominator_value": 5,
                    "denominator_unit": "ml",
                }
            ],
            "dosage_form": "Oral syrup",
        },
        headers=_headers_a(),
    )
    assert comp_conc.status_code == 200

    # Invalid partial concentration payload (denominator_value without denominator_unit) must return 400
    comp_bad = client.post(
        "/medicines/search-by-composition",
        json={"ingredients": [{"identifier": "paracetamol", "strength_value": 125, "strength_unit": "mg", "denominator_value": 5}]},
        headers=_headers_a(),
    )
    assert comp_bad.status_code == 400

    assert client.get("/stats", headers=_headers_a()).status_code == 200
    assert client.get("/medicines/updated-since?since=2026-12-01T00:00:00Z", headers=_headers_a()).status_code == 200
    assert client.post("/medicines/batch", json={"presentation_ids": [PRES_1]}, headers=_headers_a()).status_code == 200
    det = client.get(f"/medicines/{PRES_1}", headers=_headers_a())
    assert det.status_code == 200
    assert det.json()["entity_type"] == "BRANDED_PRODUCT"
    assert det.json()["routes"][0]["route_name"] == "Oral"
    assert len(det.json()["sources"]) == 1

    # /medicines/search & /v1/... parity, /sources, /relationships, /metrics
    v1_search = client.get("/v1/medicines/search?q=Dolo&sources=hospital,tata_1mg", headers=_headers_a())
    assert v1_search.status_code == 200
    assert len(v1_search.json()["items"]) == 1

    src_resp = client.get(f"/v1/medicines/{PRES_1}/sources", headers=_headers_a())
    assert src_resp.status_code == 200
    assert len(src_resp.json()["offers"]) == 1
    assert len(src_resp.json()["crosswalks"]) == 1

    rel_resp = client.get(
        f"/v1/medicines/{PRES_1}/relationships?relationship_types=BRAND_OF,PACK_VARIANT_OF",
        headers=_headers_a(),
    )
    assert rel_resp.status_code == 200
    assert {e["type"] for e in rel_resp.json()["items"]} == {"BRAND_OF", "PACK_VARIANT_OF"}

    bad_rel = client.get(f"/medicines/{PRES_1}/relationships?relationship_types=BOGUS_EDGE", headers=_headers_a())
    assert bad_rel.status_code == 400

    assert client.get("/metrics", headers=_headers_a("reader")).status_code == 403
    met = client.get("/v1/metrics", headers=_headers_a("analyst"))
    assert met.status_code == 200
    assert met.json()["requests_total"] > 0

    # Doctor & Pharmacy Production Endpoints + /v1 parity + RBAC
    assert client.get("/v1/medicines/autocomplete?q=Dolo", headers=_headers_a()).status_code == 200
    sub_r = client.get(f"/v1/medicines/{PRES_1}/substitutes", headers=_headers_a())
    assert sub_r.status_code == 200
    assert len(sub_r.json()["same_clinical_composition"]) == 1

    b_sub_r = client.post("/v1/medicines/substitutes/batch", json={"identifiers": [PRES_1, "missing"]}, headers=_headers_a())
    assert b_sub_r.status_code == 200
    assert b_sub_r.json()["items"][0]["found"] is True
    assert b_sub_r.json()["items"][1]["found"] is False

    assert client.get("/v1/clinical-drugs", headers=_headers_a()).status_code == 200
    cd_r = client.get("/v1/clinical-drugs/372665008123456789", headers=_headers_a())
    assert cd_r.status_code == 200
    assert cd_r.json()["routes"][0]["route_name"] == "Oral"
    assert client.get("/v1/clinical-drugs/372665008123456789/presentations", headers=_headers_a()).status_code == 200

    rx_r = client.post(
        "/v1/clinical/check-prescription",
        json={"proposed_presentation_ids": [PRES_1], "patient_flags": ["alcohol"], "allergy_ingredients": ["paracetamol"]},
        headers=_headers_a(),
    )
    assert rx_r.status_code == 200
    assert rx_r.json()["overall_risk_level"] == "contraindicated"

    assert client.get("/v1/ingredients/paracetamol", headers=_headers_a()).status_code == 200
    assert client.get("/v1/ingredients/paracetamol/safety-advice", headers=_headers_a()).status_code == 200
    assert client.get("/v1/dose-forms", headers=_headers_a()).status_code == 200
    assert client.get("/v1/routes", headers=_headers_a()).status_code == 200
    assert client.get("/v1/brand-families", headers=_headers_a()).status_code == 200
    assert client.get("/v1/brand-families/Dolo%20Family/medicines", headers=_headers_a()).status_code == 200
    assert client.get("/v1/sources", headers=_headers_a()).status_code == 200
    assert client.get("/v1/terminology/snomed/387517004", headers=_headers_a()).status_code == 200
    assert client.get("/v1/terminology/crosswalks", headers=_headers_a("reader")).status_code == 403
    assert client.get("/v1/terminology/crosswalks", headers=_headers_a("analyst")).status_code == 200
    assert client.get("/v1/hospital/formulary/alerts/stock?statuses=low_stock,out_of_stock", headers=_headers_a()).status_code == 200
    assert client.get("/v1/hospital/formulary/LOC-1111", headers=_headers_a()).status_code == 200
    assert client.get("/v1/hospital/aliases", headers=_headers_a()).status_code == 200
    assert client.get("/v1/hospital/settings", headers=_headers_a("reader")).status_code == 403
    assert client.get("/v1/hospital/settings", headers=_headers_a("analyst")).status_code == 200
    assert client.get("/v1/audit/events", headers=_headers_a("reader")).status_code == 403
    assert client.get("/v1/audit/events", headers=_headers_a("analyst")).status_code == 200
    assert client.get("/v1/audit/medicine-changes", headers=_headers_a("analyst")).status_code == 200
    assert client.get("/v1/audit/crosswalks", headers=_headers_a("analyst")).status_code == 200

    assert client.get(f"/medicines/{PRES_1}/candidates?policy=same_ingredients", headers=_headers_a()).status_code == 200
    assert client.get(f"/medicines/{PRES_1}/nomenclature", headers=_headers_a()).status_code == 200
    for suffix in ("ingredients", "uses", "warnings", "side-effects", "drug-interactions", "food-interactions", "safety", "images"):
        resp = client.get(f"/medicines/{PRES_1}/{suffix}", headers=_headers_a())
        assert resp.status_code == 200, f"Failed on {suffix}: {resp.text}"

    # Clinical regimen safety endpoint
    reg = client.post(
        "/clinical/check-regimen",
        json={"presentation_ids": [PRES_1], "patient_flags": ["alcohol"]},
        headers=_headers_a(),
    )
    assert reg.status_code == 200
    assert reg.json()["safety_alerts"][0]["matched_patient_flag"] is True

    # Discovery + hospital formulary
    assert client.get("/ingredients", headers=_headers_a()).status_code == 200
    assert client.get("/ingredients/paracetamol/medicines?min_strength=400&unit=mg&sources=abdm", headers=_headers_a()).status_code == 200
    assert client.get("/interactions/ingredients?ingredient_a=paracetamol", headers=_headers_a()).status_code == 200
    assert client.get("/interactions/drugs?drug=Warfarin", headers=_headers_a()).status_code == 200
    assert client.get("/interactions/safety?interaction_type=alcohol", headers=_headers_a()).status_code == 200
    assert client.get("/parties", headers=_headers_a()).status_code == 200
    assert client.get("/parties/Micro/medicines?sources=tata_1mg", headers=_headers_a()).status_code == 200
    assert client.get("/hospital/formulary", headers=_headers_a()).status_code == 200

    fb = client.get("/hospital/formulary", headers=_headers_b())
    assert fb.status_code == 200
    assert fb.headers["X-Cache"] == "MISS"
    assert fb.json()["items"][0]["tenant_id"] == TENANT_B

    assert client.get("/migrations", headers=_headers_a("reader")).status_code == 403
    assert client.post("/cache/invalidate", json={"scope": "catalog"}, headers=_headers_a("reader")).status_code == 403

    inv = client.post("/cache/invalidate", json={"scope": "catalog"}, headers=_headers_a("admin"))
    assert inv.status_code == 200
    assert inv.json()["invalidated"] is True
    assert client.get("/medicines?q=Dolo&sources=hospital,tata_1mg", headers=_headers_a()).headers["X-Cache"] == "MISS"

    redis_double.fail_mode = True
    deg = client.get("/medicines?q=Dolo&sources=hospital,tata_1mg", headers=_headers_a())
    assert deg.status_code == 200
    assert deg.headers["X-Cache"] == "DEGRADED"


def test_validation_400_and_rate_limit_429() -> None:
    client, _, _ = _build_test_client(rate_max=3)

    bad_batch = client.post("/medicines/batch", json={"presentation_ids": ["not-a-uuid"]}, headers=_headers_a())
    assert bad_batch.status_code == 400
    assert bad_batch.json()["error"]["code"] == "invalid_argument"

    bad_since = client.get("/medicines/updated-since?since=bad", headers=_headers_a())
    assert bad_since.status_code == 400

    bad_sources = client.get("/medicines?sources=bad;drop_table", headers=_headers_a())
    assert bad_sources.status_code == 400

    r3 = client.get("/v1/medicines/search?q=Dolo", headers=_headers_a())
    assert r3.status_code == 429
    assert int(r3.headers["Retry-After"]) >= 1
