"""Tests for query parsing, unit normalization, trigram similarity, and ABDM hybrid fallback."""

from __future__ import annotations

from decimal import Decimal
import json
import httpx

from pharma_core.abdm_client import AbdmHybridClient
from pharma_core.cache import RedisCacheManager
from pharma_core.context import RequestContext, load_core_config
from pharma_core.engine import MedicineIntelligenceEngine
from pharma_core.normalization import parse_search_query, string_similarity, to_mg
from pharma_core.search_queries import _strength_mg_text_regex
from tests.fakes import FakeRedis, TENANT_A, USER_A


class _StubRepo:
    def __init__(self, search_items=None) -> None:
        self.search_items = search_items if search_items is not None else []
        self.search_calls = 0

    def get_auth_entitlement_snapshot(self, *, tenant_id: str, user_subject: str) -> dict:
        return {
            "active": True,
            "tenant_id": tenant_id,
            "user_subject": user_subject,
            "member_classifications": ["public_catalog", "commercial_licensed"],
            "api_freshness_ttl_hours": 12,
            "candidate_matching_policy": "same_ingredient_and_form",
            "show_unverified_crosswalks": False,
            "entitled_sources": [],
            "expiry_timestamps": [],
        }

    def search_medicines(self, **kwargs):
        self.search_calls += 1
        return {
            "items": list(self.search_items),
            "parsed_query": {"name_text": "dolo"},
            "limit": kwargs["limit"],
            "offset": kwargs["offset"],
            "has_more": False,
            "next_cursor_parts": None,
        }


def test_query_normalization_and_similarity() -> None:
    p1 = parse_search_query("Paracetamol 0.5 g tablet")
    assert p1.name_text == "paracetamol"
    assert p1.strength_unit == "g"
    assert p1.strength_mg == Decimal("500.0")
    assert p1.dosage_form_hint == "tablet"

    p2 = parse_search_query("387517004")
    assert p2.is_numeric_sctid is True

    assert to_mg("250", "mcg") == Decimal("0.250")
    assert string_similarity("Paracetamol", "Paracetmol") > 0.45

    import re
    rx500 = re.compile(_strength_mg_text_regex(Decimal("500.0")), re.IGNORECASE)
    assert rx500.search("Azelense 500mg Tablet")
    assert rx500.search("Azithromycin 0.5 g Oral Tablet")
    assert not rx500.search("Ceftriaxone 1500mg Injection")
    assert not rx500.search("Azelense 250mg Tablet")

    rx_mcg = re.compile(_strength_mg_text_regex(Decimal("0.500")), re.IGNORECASE)
    assert rx_mcg.search("Levothyroxine 500 mcg Tablet")
    assert rx_mcg.search("Digoxin 0.5 mg Tablet")
    assert not rx_mcg.search("Levothyroxine 50 mcg Tablet")


def test_abdm_hybrid_oauth_token_cache_and_fallback() -> None:
    calls: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        calls.append(f"{request.method} {request.url.path}")
        if request.url.path == "/v1/auth/session":
            return httpx.Response(200, json={"accessToken": "abdm-tok-1", "expiresIn": 600})
        if request.url.path == "/v1/drugs/search":
            assert request.headers["Authorization"] == "Bearer abdm-tok-1"
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "conceptId": "372665008987654321",
                            "preferredTerm": "Azithromycin 500 mg Tablet",
                            "dosageForm": "Tablet",
                            "score": 0.94,
                        }
                    ]
                },
            )
        return httpx.Response(500)

    cfg = load_core_config(
        {
            "ABDM_API_ENABLED": "true",
            "ABDM_AUTH_URL": "https://abdm.example.org/v1/auth/session",
            "ABDM_DRUG_SEARCH_URL": "https://abdm.example.org/v1/drugs/search",
            "ABDM_CLIENT_ID": "cid",
            "ABDM_CLIENT_SECRET": "csec",
            "ABDM_API_KEY": "k1",
            "REDIS_URL": "redis://localhost:6379/0",
        }
    )
    redis_double = FakeRedis()
    cache = RedisCacheManager(redis_double)
    http_client = httpx.Client(transport=httpx.MockTransport(_handler))
    abdm = AbdmHybridClient(cfg, cache, http_client=http_client)
    repo = _StubRepo(search_items=[])
    engine = MedicineIntelligenceEngine(repo, cache, config=cfg, abdm_client=abdm)  # type: ignore[arg-type]

    ctx = RequestContext(tenant_id=TENANT_A, user_subject=USER_A, role="reader", scopes=("pharma:read",))

    # Local DB empty + sources=['abdm'] -> automatically falls back to live ABDM API!
    res, st = engine.search_medicines(ctx, q="Azithromycin 500 mg", sources=["abdm"])
    assert st == "MISS"
    assert res["abdm_hybrid"]["live_queried"] is True
    assert res["abdm_hybrid"]["status"] == "ok"
    assert len(res["items"]) == 1
    assert res["items"][0]["source_code"] == "abdm_live"
    assert res["items"][0]["abdm_generic_sctid"] == "372665008987654321"
    assert calls == ["POST /v1/auth/session", "GET /v1/drugs/search"]

    # When querying ONLY 'hospital', ABDM live fallback MUST NOT be called.
    res_hosp, _ = engine.search_medicines(ctx, q="Azithromycin", sources=["hospital"])
    assert res_hosp["abdm_hybrid"]["live_queried"] is False
    assert len(calls) == 2

    # When ABDM API errors out, degrades safely instead of raising 500.
    failing_http = httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(503)))
    abdm_fail = AbdmHybridClient(cfg, cache, http_client=failing_http)
    engine_fail = MedicineIntelligenceEngine(repo, cache, config=cfg, abdm_client=abdm_fail)  # type: ignore[arg-type]
    res_deg, _ = engine_fail.search_medicines(ctx, q="Cefixime", include_abdm_live=True)
    assert res_deg["abdm_hybrid"]["status"] == "unavailable"
    assert res_deg["items"] == []
