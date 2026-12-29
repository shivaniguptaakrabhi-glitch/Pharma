"""Deterministic tests for self-hosted Snowstorm SNOMED CT client and engine integration."""

from __future__ import annotations

import json
import httpx
import pytest

from pharma_core.cache import RedisCacheManager
from pharma_core.context import RequestContext, load_core_config
from pharma_core.engine import MedicineIntelligenceEngine
from pharma_core.snowstorm_client import SnowstormClient
from tests.fakes import FakeRedis, TENANT_A, USER_A


class _SnowstormStubRepo:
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

    def lookup_snomed_concept(self, *, tenant_id: str, user_subject: str, sctid: str) -> dict:
        return {"sctid": sctid, "found": False, "matches": []}


def test_snowstorm_config_rejects_remote_plain_http() -> None:
    with pytest.raises(ValueError, match="SNOWSTORM_BASE_URL"):
        load_core_config({"SNOWSTORM_ENABLED": "true", "SNOWSTORM_BASE_URL": "http://snowstorm.remote.org"})

    ok = load_core_config({"SNOWSTORM_ENABLED": "true", "SNOWSTORM_BASE_URL": "http://127.0.0.1:8080"})
    assert ok.snowstorm_enabled is True
    assert ok.snowstorm_branch == "MAIN"


def test_snowstorm_lookup_and_search_with_cache_and_engine() -> None:
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        if request.url.path.endswith("/concepts/387517004"):
            return httpx.Response(
                200,
                json={
                    "conceptId": "387517004",
                    "active": True,
                    "effectiveTime": "20250101",
                    "moduleId": "900000000000207008",
                    "fsn": {"term": "Paracetamol (substance)"},
                    "pt": {"term": "Paracetamol"},
                    "descriptions": [
                        {"descriptionId": "111", "term": "Paracetamol", "type": "SYNONYM", "lang": "en", "active": True}
                    ],
                },
            )
        if request.url.path.endswith("/concepts"):
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "conceptId": "387517004",
                            "active": True,
                            "fsn": {"term": "Paracetamol (substance)"},
                            "pt": {"term": "Paracetamol"},
                        }
                    ]
                },
            )
        return httpx.Response(404)

    cfg = load_core_config(
        {
            "SNOWSTORM_ENABLED": "true",
            "SNOWSTORM_BASE_URL": "http://127.0.0.1:8080",
            "SNOWSTORM_BRANCH": "MAIN",
        }
    )
    cache = RedisCacheManager(FakeRedis())
    mock_http = httpx.Client(transport=httpx.MockTransport(handler))
    snowstorm = SnowstormClient(cfg, cache, http_client=mock_http)
    engine = MedicineIntelligenceEngine(
        _SnowstormStubRepo(),  # type: ignore[arg-type]
        cache,
        config=cfg,
        snowstorm_client=snowstorm,
    )
    ctx = RequestContext(tenant_id=TENANT_A, user_subject=USER_A, role="reader")

    # 1. Lookup concept directly via Snowstorm (when include_snowstorm_live=True)
    res, _ = engine.lookup_snomed_concept(ctx, sctid="387517004", include_snowstorm_live=True)
    assert res["snowstorm_live_status"] == "ok"
    assert res["snowstorm_concept"]["preferred_term"] == "Paracetamol"
    assert res["snowstorm_concept"]["fsn"] == "Paracetamol (substance)"

    # 2. Search concepts directly via Snowstorm + verify Redis cache prevents duplicate HTTP call
    s1, _ = engine.search_snomed_concepts(ctx, term="Paracetamol", limit=5)
    assert s1["snowstorm_status"] == "ok"
    assert s1["items"][0]["concept_id"] == "387517004"
    s2, status2 = engine.search_snomed_concepts(ctx, term="Paracetamol", limit=5)
    assert status2 == "HIT"
    assert len(calls) == 2
