"""End-to-end tests invoking every Gold v2 MCP tool & resource against real pharma-rest-api-py via ASGITransport."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import sys

import httpx
import pytest

from app.config import load_config
from app.mcp_server import create_mcp_server
from app.rest_client import PharmaRestApiClient

_REST_API_DIR = str(Path(__file__).resolve().parents[2] / "pharma-rest-api-py")
_CORE_DIR = str(Path(__file__).resolve().parents[2] / "pharma-intelligence-core")
for _p in (_REST_API_DIR, _CORE_DIR):
    if _p not in sys.path:
        sys.path.insert(0, _p)


def _decode_tool_result(res):
    # FastMCP.call_tool returns (content_blocks, structured_dict) or CallToolResult depending on call
    if isinstance(res, tuple) and len(res) == 2 and isinstance(res[1], dict):
        return res[1]
    if hasattr(res, "structuredContent") and isinstance(res.structuredContent, dict):
        return res.structuredContent
    return json.loads(res[0].text)


def _import_rest_api_symbols():
    saved_app = {k: v for k, v in list(sys.modules.items()) if k == "app" or k.startswith("app.")}
    saved_tests = {k: v for k, v in list(sys.modules.items()) if k == "tests" or k.startswith("tests.")}
    for k in list(saved_app) + list(saved_tests):
        sys.modules.pop(k, None)
    sys.path.insert(0, _CORE_DIR)
    sys.path.insert(0, _REST_API_DIR)
    try:
        from pharma_core.cache import RedisCacheManager
        from pharma_core.rate_limit import RateLimiter
        from app.config import load_config as load_rest_cfg  # type: ignore[import-not-found]
        from app.main import create_app as create_rest_app  # type: ignore[import-not-found]
        from tests.fakes import FakeGoldV2Repository, FakeRedis, PRES_1, TENANT_A  # type: ignore[import-not-found]
        return RedisCacheManager, RateLimiter, load_rest_cfg, create_rest_app, FakeGoldV2Repository, FakeRedis, PRES_1, TENANT_A
    finally:
        for k in list(sys.modules):
            if k == "app" or k.startswith("app.") or k == "tests" or k.startswith("tests."):
                sys.modules.pop(k, None)
        sys.modules.update(saved_app)
        sys.modules.update(saved_tests)


@pytest.mark.anyio
async def test_all_mcp_v2_tools_and_resources_end_to_end() -> None:
    RedisCacheManager, RateLimiter, load_rest_cfg, create_rest_app, FakeGoldV2Repository, FakeRedis, PRES_1, TENANT_A = (
        _import_rest_api_symbols()
    )

    jwt_secret = "e2e-shared-m2m-secret-32-chars-minimum!!"
    rest_cfg = load_rest_cfg(
        {
            "AUTH_REQUIRED": "true",
            "JWT_SECRET": jwt_secret,
            "JWT_ISSUER": "pharma-mcp-server-v2",
            "JWT_AUDIENCE": "pharma-rest-api",
            "REDIS_ENABLED": "true",
        }
    )
    redis_double = FakeRedis()
    rest_app = create_rest_app(
        rest_cfg,
        repo=FakeGoldV2Repository(),  # type: ignore[arg-type]
        cache=RedisCacheManager(redis_double),
        rate_limiter=RateLimiter(200, 60000, redis_client=redis_double),
    )

    mcp_cfg = load_config(
        {
            "PHARMA_API_BASE_URL": "http://127.0.0.1:8000/v1",
            "PHARMA_API_AUTH_MODE": "jwt",
            "PHARMA_API_JWT_SECRET": jwt_secret,
            "PHARMA_API_TENANT_ID": TENANT_A,
            "PHARMA_API_USER_SUBJECT": "alice@hospital-a.org",
            "MCP_ENABLE_GOVERNANCE_TOOLS": "false",
        }
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=rest_app), base_url="http://127.0.0.1:8000") as async_http:
        client = PharmaRestApiClient(mcp_cfg, http_client=async_http)
        mcp = create_mcp_server(mcp_cfg, client)

        tools = await mcp.list_tools()
        tool_names = {t.name for t in tools}
        assert "search_medicines" in tool_names
        assert "check_prescription_safety" in tool_names
        assert "lookup_snomed_concept" in tool_names
        # Governance tool must NOT be registered when MCP_ENABLE_GOVERNANCE_TOOLS=false
        assert "inspect_governance_records" not in tool_names

        s = _decode_tool_result(await mcp.call_tool("search_medicines", {"q": "Dolo", "sources": ["abdm", "hospital"]}))
        assert s["sources_filter"] == ["abdm", "hospital"]
        assert s["items"][0]["trust_summary"]["confidence_score"] >= 0.9

        ac = _decode_tool_result(await mcp.call_tool("autocomplete_medicines", {"q": "Dolo"}))
        assert ac["items"][0]["in_hospital_formulary"] is True

        det = _decode_tool_result(await mcp.call_tool("get_medicine_details", {"identifier": PRES_1}))
        assert det["entity_type"] == "BRANDED_PRODUCT"

        srcs = _decode_tool_result(await mcp.call_tool("get_medicine_sources", {"identifier": PRES_1}))
        assert len(srcs["offers"]) == 1

        rels = _decode_tool_result(await mcp.call_tool("get_medicine_relationships", {"identifier": PRES_1}))
        assert any(e["type"] == "BRAND_OF" for e in rels["items"])

        subs = _decode_tool_result(await mcp.call_tool("recommend_substitutes", {"identifier": PRES_1}))
        assert len(subs["same_clinical_composition"]) == 1

        bsubs = _decode_tool_result(await mcp.call_tool("batch_recommend_substitutes", {"identifiers": [PRES_1, "missing"]}))
        assert bsubs["items"][0]["found"] is True
        assert bsubs["items"][1]["found"] is False

        cds = _decode_tool_result(await mcp.call_tool("search_clinical_drugs", {"q": "Paracetamol"}))
        assert cds["items"][0]["abdm_generic_sctid"] == "372665008123456789"

        cd_det = _decode_tool_result(await mcp.call_tool("get_clinical_drug_details", {"identifier": "372665008123456789"}))
        assert cd_det["routes"][0]["route_name"] == "Oral"

        comp = _decode_tool_result(
            await mcp.call_tool(
                "search_by_composition",
                {"ingredients": [{"identifier": "paracetamol", "strength_mg": 650}], "sources": ["abdm"]},
            )
        )
        assert len(comp["items"]) == 1

        by_ing = _decode_tool_result(
            await mcp.call_tool("recommend_by_ingredient", {"ingredient_identifier": "paracetamol", "min_strength": "500", "unit": "mg"})
        )
        assert len(by_ing["items"]) == 1

        ing_det = _decode_tool_result(await mcp.call_tool("get_ingredient_details", {"identifier": "paracetamol"}))
        assert ing_det["cas_number"] == "103-90-2"

        rx = _decode_tool_result(
            await mcp.call_tool(
                "check_prescription_safety",
                {
                    "proposed_presentation_ids": [PRES_1],
                    "patient_flags": ["alcohol"],
                    "allergy_ingredients": ["paracetamol"],
                },
            )
        )
        assert rx["overall_risk_level"] == "contraindicated"

        reg = _decode_tool_result(
            await mcp.call_tool("check_regimen_safety", {"presentation_ids": [PRES_1], "patient_flags": ["alcohol"]})
        )
        assert reg["safety_alerts"][0]["matched_patient_flag"] is True

        inter = _decode_tool_result(await mcp.call_tool("check_interactions_and_safety", {"identifier": PRES_1}))
        assert len(inter["warnings"]) == 1

        sct = _decode_tool_result(await mcp.call_tool("lookup_snomed_concept", {"sctid": "387517004"}))
        assert sct["found"] is True

        nom = _decode_tool_result(await mcp.call_tool("get_nomenclature_mapping", {"identifier": PRES_1}))
        assert nom["presentation_id"] == PRES_1

        forms = _decode_tool_result(await mcp.call_tool("list_catalog_entities", {"entity_kind": "dose_forms"}))
        assert forms["items"][0]["name"] == "Tablet"

        hosp = _decode_tool_result(await mcp.call_tool("get_hospital_formulary", {"mode": "stock_alerts"}))
        assert hosp["items"][0]["availability_status"] == "low_stock"

        # Resources
        res_src = await mcp.read_resource("pharma://sources")
        src_data = json.loads(list(res_src)[0].content)
        assert src_data["items"][0]["source_code"] == "abdm"
