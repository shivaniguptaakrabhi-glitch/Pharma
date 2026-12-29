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
