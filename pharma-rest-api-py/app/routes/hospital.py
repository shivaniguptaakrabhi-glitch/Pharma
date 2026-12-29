"""Tenant-isolated hospital formulary & stock endpoints."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Query, Request, Response

from app.routes.deps import AuthContext, apply_response_headers, get_service, require_auth, validate_input
from app.service import PharmaRestService
from app.validators.clinical_ops import HospitalAliasesInput, HospitalStockAlertsInput, IdentifierLookupInput
from app.validators.discovery import HospitalFormularyInput

router = APIRouter(prefix="/hospital", tags=["hospital"])


@router.get("/formulary")
def list_hospital_formulary(
    request: Request,
    response: Response,
    q: str | None = Query(default=None),
    availability_status: str | None = Query(default=None),
    limit: int = Query(default=25),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(
        HospitalFormularyInput,
        q=q,
        availability_status=availability_status,
        limit=limit,
        offset=offset,
    )
    payload, cache_status = service.list_hospital_formulary(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/formulary/alerts/stock")
def list_hospital_stock_alerts(
    request: Request,
    response: Response,
    statuses: list[str] | None = Query(default=None),
    max_stock_qty: str | None = Query(default=None),
    limit: int = Query(default=25),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(
        HospitalStockAlertsInput,
        statuses=statuses,
        max_stock_qty=max_stock_qty,
        limit=limit,
        offset=offset,
    )
    payload, cache_status = service.list_hospital_stock_alerts(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/formulary/{formulary_id}")
def get_hospital_formulary_detail(
    formulary_id: str,
    request: Request,
    response: Response,
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(IdentifierLookupInput, identifier=formulary_id)
    payload, cache_status = service.get_hospital_formulary_detail(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/aliases")
def list_hospital_aliases(
    request: Request,
    response: Response,
    q: str | None = Query(default=None),
    formulary_id: str | None = Query(default=None),
    limit: int = Query(default=25),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(
        HospitalAliasesInput,
        q=q,
        formulary_id=formulary_id,
        limit=limit,
        offset=offset,
    )
    payload, cache_status = service.list_hospital_aliases(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/settings")
def get_hospital_settings(
    request: Request,
    response: Response,
    auth_ctx: AuthContext = Depends(require_auth("analyst", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    payload, cache_status = service.get_hospital_settings(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload
