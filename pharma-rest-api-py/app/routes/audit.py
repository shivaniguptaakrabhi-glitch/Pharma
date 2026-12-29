"""Tenant-scoped provenance and compliance audit endpoints (analyst+ RBAC)."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Query, Request, Response

from app.routes.deps import AuthContext, apply_response_headers, get_service, require_auth, validate_input
from app.service import PharmaRestService
from app.validators.clinical_ops import AuditEventsInput, CrosswalkHistoryInput, MedicineAuditLogInput

router = APIRouter(prefix="/audit", tags=["audit"])


@router.get("/events")
def list_audit_events(
    request: Request,
    response: Response,
    event_category: str | None = Query(default=None),
    entity_type: str | None = Query(default=None),
    limit: int = Query(default=50),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("analyst", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(
        AuditEventsInput,
        event_category=event_category,
        entity_type=entity_type,
        limit=limit,
        offset=offset,
    )
    payload, cache_status = service.list_audit_events(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/medicine-changes")
def list_medicine_audit_log(
    request: Request,
    response: Response,
    entity_table: str | None = Query(default=None),
    entity_uuid: str | None = Query(default=None),
    operation: str | None = Query(default=None),
    limit: int = Query(default=50),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("analyst", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(
        MedicineAuditLogInput,
        entity_table=entity_table,
        entity_uuid=entity_uuid,
        operation=operation,
        limit=limit,
        offset=offset,
    )
    payload, cache_status = service.list_medicine_audit_log(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/crosswalks")
def list_crosswalk_history(
    request: Request,
    response: Response,
    crosswalk_id: str | None = Query(default=None),
    limit: int = Query(default=50),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("analyst", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(
        CrosswalkHistoryInput,
        crosswalk_id=crosswalk_id,
        limit=limit,
        offset=offset,
    )
    payload, cache_status = service.list_crosswalk_history(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload
