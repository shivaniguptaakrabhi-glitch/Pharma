"""Hardened MCP Server over pharma-rest-api-py (/v1/...) exposing full Gold v2 clinical, pharmacy, terminology & hospital tools."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import time
from typing import Annotated, Any, Awaitable, Literal, TypeVar
from urllib.parse import quote

from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.exceptions import ResourceError, ToolError
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ToolAnnotations
from pydantic import Field
from starlette.requests import Request
from starlette.responses import JSONResponse

from app.config import McpV2Config
from app.rest_client import PharmaRestApiClient, UpstreamApiError
from app.security import McpHttpSecurityMiddleware, get_stderr_audit_logger, scrub_sensitive

_T = TypeVar("_T")

_READ_ONLY = ToolAnnotations(
    readOnlyHint=True,
    destructiveHint=False,
    idempotentHint=True,
    openWorldHint=False,
)

PolicyLiteral = Literal["strict_clinical_drug", "same_ingredient_and_form", "same_ingredients"]
CatalogEntityKind = Literal[
    "ingredients",
    "dose_forms",
    "routes",
    "brand_families",
    "brand_family_medicines",
    "parties",
    "medicines_by_party",
    "sources",
]
FormularyMode = Literal["list", "detail", "stock_alerts", "aliases"]
GovernanceKind = Literal["crosswalks", "audit_events", "medicine_changes", "crosswalk_history"]


def _enc(value: str) -> str:
    return quote(value.strip(), safe="")


def _log_tool(tool_name: str, started_perf: float, *, status: str, error_code: str | None = None, args_meta: dict[str, Any] | None = None) -> None:
    logger = get_stderr_audit_logger()
    entry: dict[str, Any] = {
        "ts": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "level": "info" if status == "ok" else "warn",
        "event": "mcp_v2_tool_call",
        "tool": tool_name,
        "status": status,
        "duration_ms": round((time.perf_counter() - started_perf) * 1000.0, 2),
    }
    if error_code:
        entry["error_code"] = error_code
    if args_meta:
        entry["args"] = scrub_sensitive(args_meta)
    if status == "ok":
        logger.info(json.dumps(entry))
    else:
        logger.warning(json.dumps(entry))


async def _call_api(
    tool_name: str,
    coro: Awaitable[_T],
    *,
    args_meta: dict[str, Any] | None = None,
) -> _T:
    started = time.perf_counter()
    try:
        res = await coro
        _log_tool(tool_name, started, status="ok", args_meta=args_meta)
        return res
    except UpstreamApiError as exc:
        _log_tool(tool_name, started, status="error", error_code=exc.error_code, args_meta=args_meta)
        raise ToolError(f"{exc.error_code}: {exc.message}") from exc
    except ValueError as exc:
        _log_tool(tool_name, started, status="validation_error", args_meta=args_meta)
        raise ToolError(f"invalid_argument: {exc}") from exc


def create_mcp_server(config: McpV2Config, client: PharmaRestApiClient) -> FastMCP:
    """Register all Gold v2 clinical, pharmacy, terminology, and hospital tools on FastMCP."""
    security = TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=list(config.http_allowed_hosts),
        allowed_origins=list(config.http_allowed_origins),
    )
    mcp = FastMCP(
        name=config.server_name,
        instructions=(
            "Verified Pharma Gold v2 clinical catalog, prescribing decision support (CDS), generic/brand substitution, "
            "SNOMED CT/ABDM terminology lookup, and tenant-isolated hospital formulary tools.\n"
            "STRICT ANTI-HALLUCINATION & CLINICAL NORMS:\n"
            "1. NEVER guess or recall drug ingredients, strengths, prices, warnings, contraindications, or IDs from memory. "
            "ALWAYS call the MCP tools first; if a tool fails or returns no match, state clearly that verified data is unavailable.\n"
            "2. Always inspect clinical warnings, allergy flags, pregnancy/lactation/organ-impairment flags, and duplicate active salts "
            "before recommending substitutes or regimens, and note when prescriber (rx) review is required.\n"
            "3. NEVER print internal UUIDs (xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx) anywhere in user-facing answers.\n"
            "4. MANDATORY ON EVERY REPLY: End every medicine, composition, substitute, safety, SNOMED, or hospital formulary answer with "
            "a 'Source Information' section showing ONLY real source-specific IDs returned by the tools and the confidence score:\n"
            "   - 1mg: <source_ids.tata_1mg_id or 'Not listed in 1mg'>\n"
            "   - ABDM: <source_ids.abdm_generic_sctid / abdm_brand_sctid or 'Not listed in ABDM'>\n"
            "   - SNOMED CT: <source_ids.snomed_dose_form_sctid / ingredient snomed_sctid or 'Not listed in SNOMED CT'>\n"
            "   - Hospital: <source_ids.hospital_local_drug_code or 'Not listed in Hospital formulary'>\n"
            "   - Confidence: <percentage from trust_summary.confidence_score, e.g. 95% (0.95)>"
        ),
        host=config.http_host,
        port=config.http_port,
        streamable_http_path=config.http_path,
        stateless_http=config.stateless_http,
        max_request_body_size=config.http_max_body_bytes,
        transport_security=security,
    )

    def _effective_sources(sources: list[str] | None) -> list[str] | None:
        if sources is not None and len(sources) > 0:
            return sources
        return list(config.default_sources) if config.default_sources else None

    @mcp.custom_route("/health", methods=["GET"])
    async def health_check(_request: Request) -> JSONResponse:
        # Expose minimal non-sensitive readiness info only; never expose credentials or upstream URLs.
        upstream_ok = False
        try:
            res = await client.request_json("GET", "/health", authenticated=False)
            upstream_ok = res.get("status") == "ok"
        except UpstreamApiError:
            upstream_ok = False
        return JSONResponse(
            {
                "status": "ok" if upstream_ok else "degraded",
                "server": config.server_name,
                "version": config.server_version,
                "upstream_api_reachable": upstream_ok,
            },
            status_code=200 if upstream_ok else 503,
            headers={"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"},
        )

    # ---------- 1. Discovery, Search & Substitution Tools ----------

    @mcp.tool(
        name="search_medicines",
        title="Search Gold v2 Medicines",
        description=(
            "Search verified medicines by brand/generic name, embedded strength (e.g. 'Paracetamol 0.5 g'), "
            "GTIN barcode, hospital alias, or ABDM SCTID. Filter by sources (['abdm'], ['tata_1mg'], ['hospital'], "
            "or combinations). Returns prices, stock, trust_summary, and source provenance."
        ),
        annotations=_READ_ONLY,
    )
    async def search_medicines(
        q: Annotated[str | None, Field(default=None, max_length=200, description="Medicine query, salt, alias, GTIN, or SCTID")] = None,
        sources: Annotated[list[str] | None, Field(default=None, description="Optional source scopes: 'abdm', 'tata_1mg', 'hospital', 'abdm_live'")] = None,
        dosage_form: Annotated[str | None, Field(default=None, max_length=100, description="Exact dosage form filter (e.g. Tablet, Syrup)")] = None,
        availability_status: Annotated[str | None, Field(default=None, max_length=50, description="e.g. in_stock, low_stock, out_of_stock")] = None,
        prescription_required: Annotated[bool | None, Field(default=None)] = None,
        include_abdm_live: Annotated[bool | None, Field(default=None, description="False stays local offline; True allows live ABDM fallback")] = None,
        limit: Annotated[int, Field(default=15, ge=1, le=100)] = 15,
        offset: Annotated[int, Field(default=0, ge=0)] = 0,
    ) -> dict[str, Any]:
        eff_sources = _effective_sources(sources)
        return await _call_api(
            "search_medicines",
            client.request_json(
                "GET",
                "/medicines/search",
                params={
                    "q": q,
                    "sources": eff_sources,
                    "dosage_form": dosage_form,
                    "availability_status": availability_status,
                    "prescription_required": prescription_required,
                    "include_abdm_live": include_abdm_live,
                    "limit": limit,
                    "offset": offset,
                },
            ),
            args_meta={"q": q, "sources": eff_sources, "limit": limit},
        )

    @mcp.tool(
        name="autocomplete_medicines",
        title="Doctor Prescribing Autocomplete",
        description="Fast prescribing typeahead prioritizing in-stock hospital formulary medicines first.",
        annotations=_READ_ONLY,
    )
    async def autocomplete_medicines(
        q: Annotated[str, Field(min_length=1, max_length=200)],
        sources: Annotated[list[str] | None, Field(default=None)] = None,
        limit: Annotated[int, Field(default=10, ge=1, le=25)] = 10,
    ) -> dict[str, Any]:
        eff_sources = _effective_sources(sources)
        return await _call_api(
            "autocomplete_medicines",
            client.request_json(
                "GET",
                "/medicines/autocomplete",
                params={"q": q, "sources": eff_sources, "limit": limit},
            ),
            args_meta={"q": q, "limit": limit},
        )

    @mcp.tool(
        name="get_medicine_details",
        title="Get Medicine Presentation Details",
        description="Fetch complete medicine presentation profile by presentation_id UUID, legacy_medicine_id, GTIN, or 18-digit SCTID, including routes, sources, formulary overlay, and trust_summary.",
        annotations=_READ_ONLY,
    )
    async def get_medicine_details(
        identifier: Annotated[str, Field(min_length=1, max_length=200)],
        include_abdm_live: Annotated[bool | None, Field(default=None)] = None,
    ) -> dict[str, Any]:
        return await _call_api(
            "get_medicine_details",
            client.request_json(
                "GET",
                f"/medicines/{_enc(identifier)}",
                params={"include_abdm_live": include_abdm_live},
            ),
            args_meta={"identifier": identifier},
        )

    @mcp.tool(
        name="batch_get_medicines",
        title="Batch Fetch Medicine Profiles",
        description="Fetch full profiles and source_ids for multiple medicines in one call using presentation_id UUIDs and/or legacy Tata 1mg IDs (e.g. 1mg_drug_557944).",
        annotations=_READ_ONLY,
    )
    async def batch_get_medicines(
        presentation_ids: Annotated[list[str] | None, Field(default=None, max_length=100)] = None,
        legacy_medicine_ids: Annotated[list[str] | None, Field(default=None, max_length=100)] = None,
    ) -> dict[str, Any]:
        return await _call_api(
            "batch_get_medicines",
            client.request_json(
                "POST",
                "/medicines/batch",
                json_body={
                    "presentation_ids": list(presentation_ids or []),
                    "legacy_medicine_ids": list(legacy_medicine_ids or []),
                },
            ),
            args_meta={"pres_count": len(presentation_ids or []), "legacy_count": len(legacy_medicine_ids or [])},
        )

    @mcp.tool(
        name="get_medicine_sources",
        title="Get Medicine Provenance & Sources",
        description="Retrieve all entitled source offers, active canonical crosswalks, and hospital formulary mappings for a medicine.",
        annotations=_READ_ONLY,
    )
    async def get_medicine_sources(
        identifier: Annotated[str, Field(min_length=1, max_length=200)],
    ) -> dict[str, Any]:
        return await _call_api(
            "get_medicine_sources",
            client.request_json("GET", f"/medicines/{_enc(identifier)}/sources"),
            args_meta={"identifier": identifier},
        )

    @mcp.tool(
        name="get_medicine_relationships",
        title="Get Typed Medicine Relationships",
        description="Inspect directional clinical/commercial edges: BRAND_OF, PACK_VARIANT_OF, SAME_CLINICAL_COMPOSITION, STRENGTH_VARIANT_OF, DOSAGE_FORM_VARIANT_OF, BRAND_FAMILY_SIBLING.",
        annotations=_READ_ONLY,
    )
    async def get_medicine_relationships(
        identifier: Annotated[str, Field(min_length=1, max_length=200)],
        relationship_types: Annotated[list[str] | None, Field(default=None)] = None,
        limit: Annotated[int, Field(default=25, ge=1, le=100)] = 25,
    ) -> dict[str, Any]:
        return await _call_api(
            "get_medicine_relationships",
            client.request_json(
                "GET",
                f"/medicines/{_enc(identifier)}/relationships",
                params={"relationship_types": relationship_types, "limit": limit},
            ),
            args_meta={"identifier": identifier, "relationship_types": relationship_types},
        )

    @mcp.tool(
        name="recommend_substitutes",
        title="Recommend Generic & Formulary Substitutes",
        description="Find equivalent generic presentations and pack variants ranked by hospital formulary availability, live stock, and unit price savings.",
        annotations=_READ_ONLY,
    )
    async def recommend_substitutes(
        identifier: Annotated[str, Field(min_length=1, max_length=200)],
        policy: Annotated[PolicyLiteral | None, Field(default=None)] = None,
        only_in_stock: Annotated[bool, Field(default=False)] = False,
        limit: Annotated[int, Field(default=20, ge=1, le=100)] = 20,
    ) -> dict[str, Any]:
        return await _call_api(
            "recommend_substitutes",
            client.request_json(
                "GET",
                f"/medicines/{_enc(identifier)}/substitutes",
                params={"policy": policy, "only_in_stock": only_in_stock, "limit": limit},
            ),
            args_meta={"identifier": identifier, "only_in_stock": only_in_stock},
        )

    @mcp.tool(
        name="batch_recommend_substitutes",
        title="Batch Recommend Order Substitutes",
        description="Check generic equivalents and stocked hospital substitutes across up to 25 prescribed medicine identifiers at once.",
        annotations=_READ_ONLY,
    )
    async def batch_recommend_substitutes(
        identifiers: Annotated[list[str], Field(min_length=1, max_length=25)],
        policy: Annotated[PolicyLiteral | None, Field(default=None)] = None,
        only_in_stock: Annotated[bool, Field(default=False)] = False,
        limit_per_medicine: Annotated[int, Field(default=5, ge=1, le=20)] = 5,
    ) -> dict[str, Any]:
        return await _call_api(
            "batch_recommend_substitutes",
            client.request_json(
                "POST",
                "/medicines/substitutes/batch",
                json_body={
                    "identifiers": identifiers,
                    "policy": policy,
                    "only_in_stock": only_in_stock,
                    "limit_per_medicine": limit_per_medicine,
                },
            ),
            args_meta={"count": len(identifiers)},
        )

    # ---------- 2. Generic Clinical Drugs, Ingredients & Compositions ----------

    @mcp.tool(
        name="search_clinical_drugs",
        title="Search Canonical Clinical Drugs",
        description="Search generic clinical drugs (e.g. 'Paracetamol 650 mg Tablet') with optional dosage_form, route, release_characteristic, and ingredient_count filters.",
        annotations=_READ_ONLY,
    )
    async def search_clinical_drugs(
        q: Annotated[str | None, Field(default=None, max_length=200)] = None,
        dosage_form: Annotated[str | None, Field(default=None, max_length=100)] = None,
        route: Annotated[str | None, Field(default=None, max_length=100)] = None,
        release_characteristic: Annotated[str | None, Field(default=None, max_length=100)] = None,
        ingredient_count: Annotated[int | None, Field(default=None, ge=1, le=20)] = None,
        limit: Annotated[int, Field(default=20, ge=1, le=100)] = 20,
        offset: Annotated[int, Field(default=0, ge=0)] = 0,
    ) -> dict[str, Any]:
        return await _call_api(
            "search_clinical_drugs",
            client.request_json(
                "GET",
                "/clinical-drugs",
                params={
                    "q": q,
                    "dosage_form": dosage_form,
                    "route": route,
                    "release_characteristic": release_characteristic,
                    "ingredient_count": ingredient_count,
                    "limit": limit,
                    "offset": offset,
                },
            ),
            args_meta={"q": q, "route": route},
        )

    @mcp.tool(
        name="get_clinical_drug_details",
        title="Get Generic Clinical Monograph",
        description="Get full monograph for a generic clinical drug by UUID or ABDM generic SCTID: ingredients, routes, indications, safety advice, DDIs, formulary links, and commercial presentations.",
        annotations=_READ_ONLY,
    )
    async def get_clinical_drug_details(
        identifier: Annotated[str, Field(min_length=1, max_length=200)],
    ) -> dict[str, Any]:
        return await _call_api(
            "get_clinical_drug_details",
            client.request_json("GET", f"/clinical-drugs/{_enc(identifier)}"),
            args_meta={"identifier": identifier},
        )

    @mcp.tool(
        name="search_by_composition",
        title="Search by Multi-Ingredient Composition",
        description="Find medicines matching a salt combination, e.g. [{'identifier': 'ibuprofen', 'strength_mg': 400}, {'identifier': 'paracetamol', 'strength_mg': 325}].",
        annotations=_READ_ONLY,
    )
    async def search_by_composition(
        ingredients: Annotated[list[dict[str, Any]], Field(min_length=1, max_length=15)],
        exact_match: Annotated[bool, Field(default=True)] = True,
        dosage_form: Annotated[str | None, Field(default=None, max_length=100)] = None,
        sources: Annotated[list[str] | None, Field(default=None)] = None,
        limit: Annotated[int, Field(default=20, ge=1, le=100)] = 20,
        offset: Annotated[int, Field(default=0, ge=0)] = 0,
    ) -> dict[str, Any]:
        eff_sources = _effective_sources(sources)
        return await _call_api(
            "search_by_composition",
            client.request_json(
                "POST",
                "/medicines/search-by-composition",
                json_body={
                    "ingredients": ingredients,
                    "exact_match": exact_match,
                    "dosage_form": dosage_form,
                    "sources": eff_sources or [],
                    "limit": limit,
                    "offset": offset,
                },
            ),
            args_meta={"ingredient_count": len(ingredients), "sources": eff_sources},
        )

    @mcp.tool(
        name="recommend_by_ingredient",
        title="Filter Medicines by Active Salt & Strength",
        description="Find presentations containing a single active ingredient with mg-normalized strength range filtering (`min_strength`, `max_strength`, `unit`) and source scopes.",
        annotations=_READ_ONLY,
    )
    async def recommend_by_ingredient(
        ingredient_identifier: Annotated[str, Field(min_length=1, max_length=200)],
        strength: Annotated[str | None, Field(default=None, max_length=40)] = None,
        min_strength: Annotated[str | None, Field(default=None, max_length=40)] = None,
        max_strength: Annotated[str | None, Field(default=None, max_length=40)] = None,
        unit: Annotated[str | None, Field(default=None, max_length=40)] = None,
        sources: Annotated[list[str] | None, Field(default=None)] = None,
        limit: Annotated[int, Field(default=20, ge=1, le=100)] = 20,
        offset: Annotated[int, Field(default=0, ge=0)] = 0,
    ) -> dict[str, Any]:
        eff_sources = _effective_sources(sources)
        return await _call_api(
            "recommend_by_ingredient",
            client.request_json(
                "GET",
                f"/ingredients/{_enc(ingredient_identifier)}/medicines",
                params={
                    "strength": strength,
                    "min_strength": min_strength,
                    "max_strength": max_strength,
                    "unit": unit,
                    "sources": eff_sources,
                    "limit": limit,
                    "offset": offset,
                },
            ),
            args_meta={"ingredient": ingredient_identifier, "sources": eff_sources},
        )

    @mcp.tool(
        name="get_ingredient_details",
        title="Get Active Ingredient Profile & Safety",
        description="Inspect chemical metadata (CAS, UNII, formula, toxicity), synonyms, and source-explicit ingredient safety advice by UUID, slug, or SNOMED SCTID.",
        annotations=_READ_ONLY,
    )
    async def get_ingredient_details(
        identifier: Annotated[str, Field(min_length=1, max_length=200)],
    ) -> dict[str, Any]:
        return await _call_api(
            "get_ingredient_details",
            client.request_json("GET", f"/ingredients/{_enc(identifier)}"),
            args_meta={"identifier": identifier},
        )

    # ---------- 3. Clinical Safety, CDS & Interaction Tools ----------

    @mcp.tool(
        name="check_prescription_safety",
        title="Doctor Prescription Decision Support (CDS)",
        description=(
            "Full clinical check comparing `current_*` vs newly `proposed_*` medications, screening patient "
            "`allergy_ingredients`, `patient_flags` (pregnancy, lactation, alcohol, kidney, liver), duplicate active salts, "
            "ingredient/drug/food interactions, ingredient-level advisories, and hospital formulary stock readiness."
        ),
        annotations=_READ_ONLY,
    )
    async def check_prescription_safety(
        current_presentation_ids: Annotated[list[str] | None, Field(default=None)] = None,
        current_clinical_drug_ids: Annotated[list[str] | None, Field(default=None)] = None,
        proposed_presentation_ids: Annotated[list[str] | None, Field(default=None)] = None,
        proposed_clinical_drug_ids: Annotated[list[str] | None, Field(default=None)] = None,
        patient_flags: Annotated[list[str] | None, Field(default=None)] = None,
        allergy_ingredients: Annotated[list[str] | None, Field(default=None)] = None,
        include_ingredient_safety: Annotated[bool, Field(default=True)] = True,
    ) -> dict[str, Any]:
        return await _call_api(
            "check_prescription_safety",
            client.request_json(
                "POST",
                "/clinical/check-prescription",
                json_body={
                    "current_presentation_ids": current_presentation_ids or [],
                    "current_clinical_drug_ids": current_clinical_drug_ids or [],
                    "proposed_presentation_ids": proposed_presentation_ids or [],
                    "proposed_clinical_drug_ids": proposed_clinical_drug_ids or [],
                    "patient_flags": patient_flags or [],
                    "allergy_ingredients": allergy_ingredients or [],
                    "include_ingredient_safety": include_ingredient_safety,
                },
            ),
            args_meta={"flags": patient_flags or [], "allergies": len(allergy_ingredients or [])},
        )

    @mcp.tool(
        name="check_regimen_safety",
        title="Check Multi-Medicine Regimen Safety",
        description="Evaluate a medication list for duplicate active salts, pairwise DDIs (FK + text), food interactions, and patient condition alerts.",
        annotations=_READ_ONLY,
    )
    async def check_regimen_safety(
        presentation_ids: Annotated[list[str] | None, Field(default=None)] = None,
        clinical_drug_ids: Annotated[list[str] | None, Field(default=None)] = None,
        ingredient_ids: Annotated[list[str] | None, Field(default=None)] = None,
        patient_flags: Annotated[list[str] | None, Field(default=None)] = None,
    ) -> dict[str, Any]:
        return await _call_api(
            "check_regimen_safety",
            client.request_json(
                "POST",
                "/clinical/check-regimen",
                json_body={
                    "presentation_ids": presentation_ids or [],
                    "clinical_drug_ids": clinical_drug_ids or [],
                    "ingredient_ids": ingredient_ids or [],
                    "patient_flags": patient_flags or [],
                },
            ),
        )

    @mcp.tool(
        name="check_interactions_and_safety",
        title="Inspect Drug, Food, or Pairwise Interactions",
        description=(
            "Inspect detailed warnings, drug interactions, food interactions, and pregnancy/lactation/alcohol/renal/hepatic safety "
            "either for a medicine `identifier`, a pairwise `(ingredient_a, ingredient_b)` lookup, or an interacting `drug_query`."
        ),
        annotations=_READ_ONLY,
    )
    async def check_interactions_and_safety(
        identifier: Annotated[str | None, Field(default=None, max_length=200)] = None,
        ingredient_a: Annotated[str | None, Field(default=None, max_length=200)] = None,
        ingredient_b: Annotated[str | None, Field(default=None, max_length=200)] = None,
        drug_query: Annotated[str | None, Field(default=None, max_length=200)] = None,
        safety_type: Annotated[str | None, Field(default=None, max_length=100)] = None,
        limit: Annotated[int, Field(default=25, ge=1, le=100)] = 25,
    ) -> dict[str, Any]:
        async def _gather() -> dict[str, Any]:
            if identifier:
                eid = _enc(identifier)
                safety = await client.request_json("GET", f"/medicines/{eid}/safety", params={"interaction_type": safety_type, "limit": limit})
                ddis = await client.request_json("GET", f"/medicines/{eid}/drug-interactions", params={"limit": limit})
                food = await client.request_json("GET", f"/medicines/{eid}/food-interactions", params={"limit": limit})
                warnings = await client.request_json("GET", f"/medicines/{eid}/warnings", params={"limit": limit})
                return {
                    "identifier": identifier,
                    "safety_advice": safety.get("items") or [],
                    "drug_interactions": ddis.get("items") or [],
                    "food_interactions": food.get("items") or [],
                    "warnings": warnings.get("items") or [],
                }
            if ingredient_a:
                return await client.request_json(
                    "GET",
                    "/interactions/ingredients",
                    params={"ingredient_a": ingredient_a, "ingredient_b": ingredient_b, "limit": limit},
                )
            if drug_query:
                return await client.request_json(
                    "GET",
                    "/interactions/drugs",
                    params={"drug": drug_query, "limit": limit},
                )
            if safety_type:
                return await client.request_json(
                    "GET",
                    "/interactions/safety",
                    params={"interaction_type": safety_type, "limit": limit},
                )
            raise ValueError("Provide identifier, ingredient_a, drug_query, or safety_type.")

        return await _call_api("check_interactions_and_safety", _gather())

    # ---------- 4. SNOMED CT Terminology & Reference Tools ----------

    @mcp.tool(
        name="lookup_snomed_concept",
        title="Resolve SNOMED CT / ABDM SCTID",
        description="Look up a numeric SNOMED CT / ABDM SCTID across Gold v2 tables, optional ABDM live API, and self-hosted Snowstorm SNOMED CT.",
        annotations=_READ_ONLY,
    )
    async def lookup_snomed_concept(
        sctid: Annotated[str, Field(min_length=1, max_length=20, pattern=r"^\d+$")],
        include_abdm_live: Annotated[bool, Field(default=False)] = False,
        include_snowstorm_live: Annotated[bool | None, Field(default=None)] = None,
    ) -> dict[str, Any]:
        return await _call_api(
            "lookup_snomed_concept",
            client.request_json(
                "GET",
                f"/terminology/snomed/{_enc(sctid)}",
                params={
                    "include_abdm_live": include_abdm_live,
                    "include_snowstorm_live": include_snowstorm_live,
                },
            ),
            args_meta={"sctid": sctid},
        )

    @mcp.tool(
        name="search_snomed_concepts",
        title="Search Self-Hosted Snowstorm SNOMED CT",
        description="Search the self-hosted Snowstorm SNOMED CT server directly by clinical term to find active SNOMED CT concepts, FSN, and preferred terms.",
        annotations=_READ_ONLY,
    )
    async def search_snomed_concepts(
        term: Annotated[str, Field(min_length=1, max_length=200)],
        active_only: Annotated[bool, Field(default=True)] = True,
        limit: Annotated[int, Field(default=10, ge=1, le=50)] = 10,
    ) -> dict[str, Any]:
        return await _call_api(
            "search_snomed_concepts",
            client.request_json(
                "GET",
                "/terminology/snomed/search",
                params={"term": term, "active_only": active_only, "limit": limit},
            ),
            args_meta={"term": term, "limit": limit},
        )

    @mcp.tool(
        name="get_nomenclature_mapping",
        title="Get Medicine Nomenclature & Crosswalk Mapping",
        description="View verified/suggested ABDM SCTID nomenclature mappings and confidence scores for a presentation.",
        annotations=_READ_ONLY,
    )
    async def get_nomenclature_mapping(
        identifier: Annotated[str, Field(min_length=1, max_length=200)],
        include_abdm_live: Annotated[bool, Field(default=False)] = False,
    ) -> dict[str, Any]:
        return await _call_api(
            "get_nomenclature_mapping",
            client.request_json(
                "GET",
                f"/medicines/{_enc(identifier)}/nomenclature",
                params={"include_abdm_live": include_abdm_live},
            ),
            args_meta={"identifier": identifier},
        )

    @mcp.tool(
        name="list_catalog_entities",
        title="Browse Reference Catalog Entities & Sources",
        description="Browse ingredients, dose_forms, routes, brand_families, brand_family_medicines, parties (manufacturers/marketers), medicines_by_party, or active entitled sources.",
        annotations=_READ_ONLY,
    )
    async def list_catalog_entities(
        entity_kind: Annotated[CatalogEntityKind, Field(...)],
        q: Annotated[str | None, Field(default=None, max_length=200, description="Query string or party/brand-family name when filtering")] = None,
        role: Annotated[Literal["manufacturer", "marketer"] | None, Field(default=None)] = None,
        sources: Annotated[list[str] | None, Field(default=None)] = None,
        limit: Annotated[int, Field(default=25, ge=1, le=100)] = 25,
        offset: Annotated[int, Field(default=0, ge=0)] = 0,
    ) -> dict[str, Any]:
        async def _fetch() -> dict[str, Any]:
            if entity_kind == "ingredients":
                return await client.request_json("GET", "/ingredients", params={"q": q, "limit": limit, "offset": offset})
            if entity_kind == "dose_forms":
                return await client.request_json("GET", "/dose-forms", params={"q": q, "limit": limit, "offset": offset})
            if entity_kind == "routes":
                return await client.request_json("GET", "/routes", params={"q": q, "limit": limit, "offset": offset})
            if entity_kind == "brand_families":
                return await client.request_json("GET", "/brand-families", params={"q": q, "limit": limit, "offset": offset})
            if entity_kind == "brand_family_medicines":
                if not q:
                    raise ValueError("q (brand family UUID, SCTID, or name) is required for entity_kind='brand_family_medicines'")
                return await client.request_json("GET", f"/brand-families/{_enc(q)}/medicines", params={"limit": limit, "offset": offset})
            if entity_kind == "parties":
                return await client.request_json("GET", "/parties", params={"q": q, "role": role, "limit": limit, "offset": offset})
            if entity_kind == "medicines_by_party":
                if not q:
                    raise ValueError("q (party_name) is required for entity_kind='medicines_by_party'")
                return await client.request_json(
                    "GET",
                    f"/parties/{_enc(q)}/medicines",
                    params={"role": role, "sources": _effective_sources(sources), "limit": limit, "offset": offset},
                )
            return await client.request_json("GET", "/sources")

        return await _call_api("list_catalog_entities", _fetch(), args_meta={"entity_kind": entity_kind, "q": q})

    # ---------- 5. Tenant-Isolated Hospital Formulary & Stock Alerts ----------

    @mcp.tool(
        name="get_hospital_formulary",
        title="Query Tenant Hospital Formulary & Stock",
        description="Inspect tenant-isolated hospital formulary (`mode='list'`), item detail (`'detail'`), low/out-of-stock alerts (`'stock_alerts'`), or hospital local aliases (`'aliases'`).",
        annotations=_READ_ONLY,
    )
    async def get_hospital_formulary(
        mode: Annotated[FormularyMode, Field(default="list")] = "list",
        q: Annotated[str | None, Field(default=None, max_length=200)] = None,
        formulary_id: Annotated[str | None, Field(default=None, max_length=200)] = None,
        availability_status: Annotated[str | None, Field(default=None, max_length=50)] = None,
        statuses: Annotated[list[str] | None, Field(default=None)] = None,
        limit: Annotated[int, Field(default=25, ge=1, le=100)] = 25,
        offset: Annotated[int, Field(default=0, ge=0)] = 0,
    ) -> dict[str, Any]:
        async def _fetch() -> dict[str, Any]:
            if mode == "detail":
                target = formulary_id or q
                if not target:
                    raise ValueError("formulary_id or q (local_drug_code) is required when mode='detail'")
                return await client.request_json("GET", f"/hospital/formulary/{_enc(target)}")
            if mode == "stock_alerts":
                return await client.request_json(
                    "GET",
                    "/hospital/formulary/alerts/stock",
                    params={"statuses": statuses, "limit": limit, "offset": offset},
                )
            if mode == "aliases":
                return await client.request_json(
                    "GET",
                    "/hospital/aliases",
                    params={"q": q, "formulary_id": formulary_id, "limit": limit, "offset": offset},
                )
            return await client.request_json(
                "GET",
                "/hospital/formulary",
                params={"q": q, "availability_status": availability_status, "limit": limit, "offset": offset},
            )

        return await _call_api("get_hospital_formulary", _fetch(), args_meta={"mode": mode, "q": q})

    # ---------- Optional Governance Tools (Only registered if explicitly enabled!) ----------

    if config.enable_crosswalk_and_audit_tools:
        @mcp.tool(
            name="inspect_governance_records",
            title="Inspect Crosswalks & Audit Logs (Analyst)",
            description="Inspect pending crosswalks, tenant audit events, medicine change logs, or crosswalk history (requires analyst role upstream).",
            annotations=_READ_ONLY,
        )
        async def inspect_governance_records(
            record_kind: Annotated[GovernanceKind, Field(...)],
            verification_status: Annotated[str | None, Field(default=None)] = None,
            event_category: Annotated[str | None, Field(default=None)] = None,
            limit: Annotated[int, Field(default=25, ge=1, le=100)] = 25,
            offset: Annotated[int, Field(default=0, ge=0)] = 0,
        ) -> dict[str, Any]:
            async def _fetch() -> dict[str, Any]:
                if record_kind == "crosswalks":
                    return await client.request_json(
                        "GET",
                        "/terminology/crosswalks",
                        params={"verification_status": verification_status, "limit": limit, "offset": offset},
                    )
                if record_kind == "audit_events":
                    return await client.request_json(
                        "GET",
                        "/audit/events",
                        params={"event_category": event_category, "limit": limit, "offset": offset},
                    )
                if record_kind == "medicine_changes":
                    return await client.request_json("GET", "/audit/medicine-changes", params={"limit": limit, "offset": offset})
                return await client.request_json("GET", "/audit/crosswalks", params={"limit": limit, "offset": offset})

            return await _call_api("inspect_governance_records", _fetch(), args_meta={"record_kind": record_kind})

    # ---------- Resources ----------

    @mcp.resource(
        "pharma://medicine/{identifier}",
        name="gold-medicine-profile",
        title="Gold v2 Medicine Profile",
        description="Canonical presentation profile, trust_summary, routes, sources, and formulary status.",
        mime_type="application/json",
    )
    async def medicine_resource(identifier: str) -> str:
        try:
            data = await client.request_json("GET", f"/medicines/{_enc(identifier)}")
        except UpstreamApiError as exc:
            raise ResourceError(f"{exc.error_code}: {exc.message}") from exc
        return json.dumps(data, ensure_ascii=False, indent=2)

    @mcp.resource(
        "pharma://clinical-drug/{identifier}",
        name="gold-clinical-drug-monograph",
        title="Gold v2 Clinical Drug Monograph",
        description="Generic clinical drug profile, routes, ingredients, safety evidence, and commercial packs.",
        mime_type="application/json",
    )
    async def clinical_drug_resource(identifier: str) -> str:
        try:
            data = await client.request_json("GET", f"/clinical-drugs/{_enc(identifier)}")
        except UpstreamApiError as exc:
            raise ResourceError(f"{exc.error_code}: {exc.message}") from exc
        return json.dumps(data, ensure_ascii=False, indent=2)

    @mcp.resource(
        "pharma://ingredient/{identifier}",
        name="gold-ingredient-profile",
        title="Gold v2 Ingredient Profile",
        description="Chemical properties, synonyms, SNOMED release status, and safety advice for an active salt.",
        mime_type="application/json",
    )
    async def ingredient_resource(identifier: str) -> str:
        try:
            data = await client.request_json("GET", f"/ingredients/{_enc(identifier)}")
        except UpstreamApiError as exc:
            raise ResourceError(f"{exc.error_code}: {exc.message}") from exc
        return json.dumps(data, ensure_ascii=False, indent=2)

    @mcp.resource(
        "pharma://sources",
        name="tenant-entitled-sources",
        title="Entitled Catalog Sources",
        description="Active catalog sources, license policies, and entitlement expiries visible to the current tenant.",
        mime_type="application/json",
    )
    async def sources_resource() -> str:
        try:
            data = await client.request_json("GET", "/sources")
        except UpstreamApiError as exc:
            raise ResourceError(f"{exc.error_code}: {exc.message}") from exc
        return json.dumps(data, ensure_ascii=False, indent=2)

    # ---------- Prompts ----------

    @mcp.prompt(
        name="doctor-prescribe-check",
        title="Doctor Prescription Decision Support Workflow",
        description="Screen proposed medicines against current meds, patient allergies, organ flags, and hospital stock.",
    )
    def doctor_prescribe_check_prompt(proposed_medicine: str, patient_conditions: str = "", allergies: str = "") -> str:
        return (
            f"Evaluate prescribing '{proposed_medicine}' (conditions: '{patient_conditions}', allergies: '{allergies}').\n"
            "1. Use `autocomplete_medicines` or `search_medicines` to resolve UUIDs and hospital formulary stock.\n"
            "2. Run `check_prescription_safety` with `proposed_presentation_ids`, `patient_flags`, and `allergy_ingredients`.\n"
            "3. If contraindicated or out-of-stock, call `recommend_substitutes` (`only_in_stock=True`) or `search_clinical_drugs`."
        )

    @mcp.prompt(
        name="recommend-cheaper-substitute",
        title="Recommend Cheaper Same-Salt Hospital/Catalog Substitutes",
        description="Compare same-composition equivalents ranked by hospital stock and unit price savings with safety checks.",
    )
    def recommend_cheaper_substitute_prompt(medicine_name_or_id: str) -> str:
        return (
            f"Find verified cheaper same-composition substitutes for '{medicine_name_or_id}'.\n"
            "1. Resolve the index presentation using `search_medicines`.\n"
            "2. Call `recommend_substitutes` with `only_in_stock=True` to compare unit price savings.\n"
            "3. Call `check_interactions_and_safety` so all critical patient warnings remain visible."
        )

    @mcp.prompt(
        name="source-comparison",
        title="Compare ABDM, Tata 1mg & Hospital Provenance",
        description="Inspect source provenance, crosswalk confidence, and commercial/clinical availability for a medicine.",
    )
    def source_comparison_prompt(medicine_name_or_id: str) -> str:
        return (
            f"Compare source provenance for '{medicine_name_or_id}'.\n"
            "1. Call `search_medicines` across sources (`['abdm', 'tata_1mg', 'hospital']`).\n"
            "2. Call `get_medicine_sources` and `get_nomenclature_mapping` to list crosswalk confidence and license status."
        )

    @mcp.prompt(
        name="clinical-drug-review",
        title="Review Generic Clinical Drug Monograph",
        description="Inspect ingredients, routes, clinical indications, safety, and commercial packs for a generic drug or SCTID.",
    )
    def clinical_drug_review_prompt(clinical_drug_or_sctid: str) -> str:
        return (
            f"Review generic clinical drug '{clinical_drug_or_sctid}'.\n"
            "1. Call `search_clinical_drugs` or `get_clinical_drug_details`.\n"
            "2. Summarize active salts, SNOMED status, routes of administration, safety alerts, and stocked hospital packs."
        )

    return mcp


def create_http_app(config: McpV2Config, client: PharmaRestApiClient, mcp: FastMCP | None = None):
    """Build hardened Starlette Streamable HTTP app with DNS-rebinding protection and fail-closed Bearer/JWT auth."""
    server = mcp or create_mcp_server(config, client)
    starlette_app = server.streamable_http_app()
    starlette_app.add_middleware(McpHttpSecurityMiddleware, config=config)
    return starlette_app
