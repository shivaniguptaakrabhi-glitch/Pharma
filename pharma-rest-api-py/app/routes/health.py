"""Health, readiness, stats, schema migrations, and Redis epoch invalidation endpoints."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Request, Response
from fastapi.responses import JSONResponse

from app.routes.deps import AuthContext, apply_response_headers, get_service, require_auth, validate_input
from app.service import PharmaRestService
from app.validators.discovery import CacheInvalidateInput

router = APIRouter(tags=["health-and-ops"])


@router.get("/health")
def health(request: Request) -> dict[str, Any]:
    config = request.app.state.config
    return {
        "status": "ok",
        "service": config.service_name,
        "version": config.service_version,
    }


@router.get("/ready")
def ready(service: PharmaRestService = Depends(get_service)) -> Response:
    report = service.readiness()
    status_code = 200 if report.get("status") == "ok" else 503
    return JSONResponse(status_code=status_code, content=report)


@router.get("/stats")
def stats(
    request: Request,
    response: Response,
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    payload, cache_status = service.get_stats(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/migrations")
def migrations(
    request: Request,
    response: Response,
    auth_ctx: AuthContext = Depends(require_auth("analyst", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    items = service.list_migrations(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
    )
    apply_response_headers(request, response, auth_ctx, "BYPASS")
    return {"items": items}


@router.post("/cache/invalidate")
def invalidate_cache(
    body: dict[str, Any],
    request: Request,
    response: Response,
    auth_ctx: AuthContext = Depends(require_auth("admin", "pharma:admin")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(CacheInvalidateInput, **body)
    result = service.invalidate_cache(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, "BYPASS")
    return result


@router.get("/metrics")
def metrics(
    request: Request,
    response: Response,
    auth_ctx: AuthContext = Depends(require_auth("analyst", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    snapshot = service.get_metrics(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
    )
    apply_response_headers(request, response, auth_ctx, "BYPASS")
    return snapshot
