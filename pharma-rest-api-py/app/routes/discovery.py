"""Discovery endpoints for ingredients, interactions, and manufacturers/marketers (parties)."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Query, Request, Response

from app.routes.deps import AuthContext, apply_response_headers, get_service, require_auth, validate_input
from app.service import PharmaRestService
from app.validators.clinical_ops import IdentifierLookupInput
from app.validators.discovery import (
    IngredientInteractionsInput,
    IngredientMedicinesInput,
    ListPartiesInput,
    ListSearchInput,
    PartyMedicinesInput,
    SearchDrugInteractionsInput,
    SearchSafetyInteractionsInput,
)

router = APIRouter(tags=["discovery"])


@router.get("/ingredients")
def list_ingredients(
    request: Request,
    response: Response,
    q: str | None = Query(default=None),
    limit: int = Query(default=25),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(ListSearchInput, q=q, limit=limit, offset=offset)
    payload, cache_status = service.list_ingredients(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/ingredients/{ingredient_identifier}/medicines")
def search_medicines_by_ingredient(
    ingredient_identifier: str,
    request: Request,
    response: Response,
    strength: str | None = Query(default=None),
    min_strength: str | None = Query(default=None),
    max_strength: str | None = Query(default=None),
    lt_strength: str | None = Query(default=None),
    gt_strength: str | None = Query(default=None),
    unit: str | None = Query(default=None),
    sources: list[str] | None = Query(default=None),
    limit: int = Query(default=25),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(
        IngredientMedicinesInput,
        ingredient_identifier=ingredient_identifier,
        strength=strength,
        min_strength=min_strength,
        max_strength=max_strength,
        lt_strength=lt_strength,
        gt_strength=gt_strength,
        unit=unit,
        sources=sources,
        limit=limit,
        offset=offset,
    )
    payload, cache_status = service.search_medicines_by_ingredient(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/interactions/ingredients")
def get_ingredient_interactions(
    request: Request,
    response: Response,
    ingredient_a: str = Query(...),
    ingredient_b: str | None = Query(default=None),
    limit: int = Query(default=25),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(
        IngredientInteractionsInput,
        ingredient_a=ingredient_a,
        ingredient_b=ingredient_b,
        limit=limit,
        offset=offset,
    )
    payload, cache_status = service.get_ingredient_interactions(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/interactions/drugs")
def search_drug_interactions(
    request: Request,
    response: Response,
    drug: str | None = Query(default=None),
    severity: str | None = Query(default=None),
    limit: int = Query(default=25),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(SearchDrugInteractionsInput, drug=drug, severity=severity, limit=limit, offset=offset)
    payload, cache_status = service.search_drug_interactions(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/interactions/safety")
def search_safety_interactions(
    request: Request,
    response: Response,
    interaction_type: str | None = Query(default=None),
    status: str | None = Query(default=None),
    limit: int = Query(default=25),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(
        SearchSafetyInteractionsInput,
        interaction_type=interaction_type,
        status=status,
        limit=limit,
        offset=offset,
    )
    payload, cache_status = service.search_safety_interactions(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/parties")
def list_parties(
    request: Request,
    response: Response,
    role: str | None = Query(default=None),
    q: str | None = Query(default=None),
    limit: int = Query(default=25),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(ListPartiesInput, role=role, q=q, limit=limit, offset=offset)
    payload, cache_status = service.list_parties(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/parties/{party_name}/medicines")
def medicines_by_party(
    party_name: str,
    request: Request,
    response: Response,
    role: str | None = Query(default=None),
    sources: list[str] | None = Query(default=None),
    limit: int = Query(default=25),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(
        PartyMedicinesInput,
        party_name=party_name,
        role=role,
        sources=sources,
        limit=limit,
        offset=offset,
    )
    payload, cache_status = service.medicines_by_party(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/ingredients/{ingredient_identifier}")
def get_ingredient_detail(
    ingredient_identifier: str,
    request: Request,
    response: Response,
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(IdentifierLookupInput, identifier=ingredient_identifier)
    payload, cache_status = service.get_ingredient_profile(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/ingredients/{ingredient_identifier}/safety-advice")
def get_ingredient_safety_advice(
    ingredient_identifier: str,
    request: Request,
    response: Response,
    limit: int = Query(default=50),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(IdentifierLookupInput, identifier=ingredient_identifier, limit=limit, offset=offset)
    payload, cache_status = service.get_ingredient_safety_advice(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/dose-forms")
def list_dose_forms(
    request: Request,
    response: Response,
    q: str | None = Query(default=None),
    limit: int = Query(default=50),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(ListSearchInput, q=q, limit=limit, offset=offset)
    payload, cache_status = service.list_dose_forms(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/routes")
def list_routes(
    request: Request,
    response: Response,
    q: str | None = Query(default=None),
    limit: int = Query(default=50),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(ListSearchInput, q=q, limit=limit, offset=offset)
    payload, cache_status = service.list_routes(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/brand-families")
def list_brand_families(
    request: Request,
    response: Response,
    q: str | None = Query(default=None),
    limit: int = Query(default=25),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(ListSearchInput, q=q, limit=limit, offset=offset)
    payload, cache_status = service.list_brand_families(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/brand-families/{identifier}/medicines")
def get_brand_family_medicines(
    identifier: str,
    request: Request,
    response: Response,
    limit: int = Query(default=25),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(IdentifierLookupInput, identifier=identifier, limit=limit, offset=offset)
    payload, cache_status = service.get_brand_family_medicines(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/sources")
def list_sources(
    request: Request,
    response: Response,
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    payload, cache_status = service.list_sources(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload
