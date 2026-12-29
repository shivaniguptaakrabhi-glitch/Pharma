"""Generic clinical drug catalog, monographs, and commercial presentation lookup endpoints."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Query, Request, Response

from app.routes.deps import AuthContext, apply_response_headers, get_service, require_auth, validate_input
from app.service import PharmaRestService
from app.validators.clinical_ops import (
    ClinicalDrugPresentationsInput,
    IdentifierLookupInput,
    ListClinicalDrugsInput,
)

router = APIRouter(prefix="/clinical-drugs", tags=["clinical-drugs"])


@router.get("")
def list_clinical_drugs(
    request: Request,
    response: Response,
    q: str | None = Query(default=None),
    dosage_form: str | None = Query(default=None),
    route: str | None = Query(default=None),
    release_characteristic: str | None = Query(default=None),
    ingredient_count: int | None = Query(default=None),
    limit: int = Query(default=25),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(
        ListClinicalDrugsInput,
        q=q,
        dosage_form=dosage_form,
        route=route,
        release_characteristic=release_characteristic,
        ingredient_count=ingredient_count,
        limit=limit,
        offset=offset,
    )
    payload, cache_status = service.list_clinical_drugs(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/{identifier}")
def get_clinical_drug_detail(
    identifier: str,
    request: Request,
    response: Response,
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(IdentifierLookupInput, identifier=identifier)
    payload, cache_status = service.get_clinical_drug_profile(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/{identifier}/presentations")
def get_clinical_drug_presentations(
    identifier: str,
    request: Request,
    response: Response,
    sources: list[str] | None = Query(default=None),
    limit: int = Query(default=25),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(
        ClinicalDrugPresentationsInput,
        identifier=identifier,
        sources=sources,
        limit=limit,
        offset=offset,
    )
    payload, cache_status = service.get_clinical_drug_presentations(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload
