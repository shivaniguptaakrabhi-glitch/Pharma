"""Terminology endpoints for unified SNOMED CT / ABDM concept resolution and crosswalk review queues."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Query, Request, Response

from app.routes.deps import AuthContext, apply_response_headers, get_service, require_auth, validate_input
from app.service import PharmaRestService
from app.validators.clinical_ops import CrosswalksQueueInput, SnomedLookupInput, SnomedSearchInput

router = APIRouter(prefix="/terminology", tags=["terminology"])


@router.get("/snomed/search")
def search_snomed_concepts(
    request: Request,
    response: Response,
    term: str = Query(..., min_length=1, max_length=200),
    active_only: bool = Query(default=True),
    limit: int = Query(default=10, ge=1, le=50),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(SnomedSearchInput, term=term, active_only=active_only, limit=limit)
    payload, cache_status = service.search_snomed_concepts(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/snomed/{sctid}")
def lookup_snomed_concept(
    sctid: str,
    request: Request,
    response: Response,
    include_abdm_live: bool | None = Query(default=None),
    include_snowstorm_live: bool | None = Query(default=None),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(
        SnomedLookupInput,
        sctid=sctid,
        include_abdm_live=include_abdm_live,
        include_snowstorm_live=include_snowstorm_live,
    )
    payload, cache_status = service.lookup_snomed_concept(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/crosswalks")
def list_crosswalks(
    request: Request,
    response: Response,
    verification_status: str | None = Query(default=None),
    entity_type: str | None = Query(default=None),
    source_code: str | None = Query(default=None),
    max_confidence: str | None = Query(default=None),
    limit: int = Query(default=25),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("analyst", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(
        CrosswalksQueueInput,
        verification_status=verification_status,
        entity_type=entity_type,
        source_code=source_code,
        max_confidence=max_confidence,
        limit=limit,
        offset=offset,
    )
    payload, cache_status = service.list_crosswalks(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload
