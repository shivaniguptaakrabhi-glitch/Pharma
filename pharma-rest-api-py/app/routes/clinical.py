"""Clinical rules endpoints for multi-medicine regimen checking."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Request, Response

from app.routes.deps import AuthContext, apply_response_headers, get_service, require_auth, validate_input
from app.service import PharmaRestService
from app.validators.clinical_ops import PrescriptionCheckInput
from app.validators.discovery import RegimenCheckInput

router = APIRouter(prefix="/clinical", tags=["clinical-rules"])


@router.post("/check-regimen")
def check_regimen(
    body: dict[str, Any],
    request: Request,
    response: Response,
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(RegimenCheckInput, **body)
    payload, cache_status = service.check_regimen_safety(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.post("/check-prescription")
def check_prescription(
    body: dict[str, Any],
    request: Request,
    response: Response,
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    """Doctor CDS check comparing current vs proposed medications, allergies, ingredient safety, and hospital stock."""
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(PrescriptionCheckInput, **body)
    payload, cache_status = service.check_prescription(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload
