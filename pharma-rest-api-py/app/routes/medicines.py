"""Medicine presentation search, composition search, delta sync, batch, candidates, nomenclature, and children."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Query, Request, Response

from app.routes.deps import AuthContext, apply_response_headers, get_service, require_auth, validate_input
from app.service import PharmaRestService
from app.validators.clinical_ops import AutocompleteInput, BatchSubstitutesInput, SubstitutesInput
from app.validators.discovery import CompositionCandidatesInput, RelationshipListInput
from app.validators.medicine import (
    BatchGetMedicinesInput,
    CompositionSearchInput,
    MedicineChildInput,
    MedicineIdentifierInput,
    MedicineSafetyInput,
    NomenclatureLookupInput,
    SearchMedicinesInput,
    UpdatedSinceInput,
)

router = APIRouter(prefix="/medicines", tags=["medicines"])


def _execute_search(
    *,
    request: Request,
    response: Response,
    auth_ctx: AuthContext,
    service: PharmaRestService,
    q: str | None,
    dosage_form: str | None,
    availability_status: str | None,
    prescription_required: bool | None,
    sources: list[str] | None,
    include_abdm_live: bool | None,
    limit: int,
    offset: int,
    cursor: str | None,
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(
        SearchMedicinesInput,
        q=q,
        dosage_form=dosage_form,
        availability_status=availability_status,
        prescription_required=prescription_required,
        sources=sources,
        include_abdm_live=include_abdm_live,
        limit=limit,
        offset=offset,
        cursor=cursor,
    )
    payload, cache_status = service.search_medicines(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("")
def search_medicines(
    request: Request,
    response: Response,
    q: str | None = Query(default=None),
    dosage_form: str | None = Query(default=None),
    availability_status: str | None = Query(default=None),
    prescription_required: bool | None = Query(default=None),
    sources: list[str] | None = Query(default=None),
    include_abdm_live: bool | None = Query(default=None),
    limit: int = Query(default=10),
    offset: int = Query(default=0),
    cursor: str | None = Query(default=None),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    return _execute_search(
        request=request,
        response=response,
        auth_ctx=auth_ctx,
        service=service,
        q=q,
        dosage_form=dosage_form,
        availability_status=availability_status,
        prescription_required=prescription_required,
        sources=sources,
        include_abdm_live=include_abdm_live,
        limit=limit,
        offset=offset,
        cursor=cursor,
    )


@router.get("/search")
def search_medicines_alias(
    request: Request,
    response: Response,
    q: str | None = Query(default=None),
    dosage_form: str | None = Query(default=None),
    availability_status: str | None = Query(default=None),
    prescription_required: bool | None = Query(default=None),
    sources: list[str] | None = Query(default=None),
    include_abdm_live: bool | None = Query(default=None),
    limit: int = Query(default=10),
    offset: int = Query(default=0),
    cursor: str | None = Query(default=None),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    return _execute_search(
        request=request,
        response=response,
        auth_ctx=auth_ctx,
        service=service,
        q=q,
        dosage_form=dosage_form,
        availability_status=availability_status,
        prescription_required=prescription_required,
        sources=sources,
        include_abdm_live=include_abdm_live,
        limit=limit,
        offset=offset,
        cursor=cursor,
    )


@router.post("/search-by-composition")
def search_medicines_by_composition(
    body: dict[str, Any],
    request: Request,
    response: Response,
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(CompositionSearchInput, **body)
    payload, cache_status = service.search_medicines_by_composition(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/updated-since")
def updated_since(
    request: Request,
    response: Response,
    since: str = Query(...),
    limit: int = Query(default=50),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(UpdatedSinceInput, since=since, limit=limit, offset=offset)
    payload, cache_status = service.list_updated_medicines(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.post("/batch")
def batch_medicines(
    body: dict[str, Any],
    request: Request,
    response: Response,
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(BatchGetMedicinesInput, **body)
    payload, cache_status = service.batch_get_medicines(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/autocomplete")
def autocomplete_medicines(
    request: Request,
    response: Response,
    q: str = Query(...),
    sources: list[str] | None = Query(default=None),
    limit: int = Query(default=10),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(AutocompleteInput, q=q, sources=sources, limit=limit)
    payload, cache_status = service.autocomplete_medicines(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.post("/substitutes/batch")
def batch_medicine_substitutes(
    body: dict[str, Any],
    request: Request,
    response: Response,
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(BatchSubstitutesInput, **body)
    payload, cache_status = service.batch_medicine_substitutes(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/{identifier}")
def get_medicine_detail(
    identifier: str,
    request: Request,
    response: Response,
    include_abdm_live: bool | None = Query(default=None),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(MedicineIdentifierInput, identifier=identifier, include_abdm_live=include_abdm_live)
    payload, cache_status = service.get_medicine_detail(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/{identifier}/candidates")
def get_composition_candidates(
    identifier: str,
    request: Request,
    response: Response,
    policy: str | None = Query(default=None),
    limit: int = Query(default=10),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(
        CompositionCandidatesInput,
        identifier=identifier,
        policy=policy,
        limit=limit,
        offset=offset,
    )
    payload, cache_status = service.get_composition_candidates(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/{identifier}/sources")
def get_medicine_sources(
    identifier: str,
    request: Request,
    response: Response,
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(MedicineIdentifierInput, identifier=identifier)
    payload, cache_status = service.get_medicine_sources(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/{identifier}/relationships")
def get_medicine_relationships(
    identifier: str,
    request: Request,
    response: Response,
    relationship_types: list[str] | None = Query(default=None),
    limit: int = Query(default=10),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(
        RelationshipListInput,
        identifier=identifier,
        relationship_types=relationship_types,
        limit=limit,
        offset=offset,
    )
    payload, cache_status = service.get_medicine_relationships(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/{identifier}/substitutes")
def get_medicine_substitutes(
    identifier: str,
    request: Request,
    response: Response,
    policy: str | None = Query(default=None),
    only_in_stock: bool = Query(default=False),
    limit: int = Query(default=10),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(
        SubstitutesInput,
        identifier=identifier,
        policy=policy,
        only_in_stock=only_in_stock,
        limit=limit,
        offset=offset,
    )
    payload, cache_status = service.get_medicine_substitutes(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/{identifier}/nomenclature")
def get_nomenclature_mapping(
    identifier: str,
    request: Request,
    response: Response,
    include_abdm_live: bool | None = Query(default=None),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(
        NomenclatureLookupInput,
        identifier=identifier,
        include_abdm_live=include_abdm_live,
    )
    payload, cache_status = service.get_nomenclature_mapping(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


@router.get("/{identifier}/safety")
def get_medicine_safety(
    identifier: str,
    request: Request,
    response: Response,
    interaction_type: str | None = Query(default=None),
    limit: int = Query(default=50),
    offset: int = Query(default=0),
    auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
    service: PharmaRestService = Depends(get_service),
) -> dict[str, Any]:
    assert auth_ctx.principal.tenant_id is not None
    req = validate_input(
        MedicineSafetyInput,
        identifier=identifier,
        interaction_type=interaction_type,
        limit=limit,
        offset=offset,
    )
    payload, cache_status = service.get_medicine_children(
        tenant_id=auth_ctx.principal.tenant_id,
        user_subject=auth_ctx.principal.sub,
        child_kind="safety",
        req=req,
    )
    apply_response_headers(request, response, auth_ctx, cache_status)
    return payload


def _register_child_route(path_suffix: str, child_kind: Any) -> None:
    def _handler(
        identifier: str,
        request: Request,
        response: Response,
        limit: int = Query(default=50),
        offset: int = Query(default=0),
        auth_ctx: AuthContext = Depends(require_auth("reader", "pharma:read")),
        service: PharmaRestService = Depends(get_service),
    ) -> dict[str, Any]:
        assert auth_ctx.principal.tenant_id is not None
        req = validate_input(MedicineChildInput, identifier=identifier, limit=limit, offset=offset)
        payload, cache_status = service.get_medicine_children(
            tenant_id=auth_ctx.principal.tenant_id,
            user_subject=auth_ctx.principal.sub,
            child_kind=child_kind,
            req=req,
        )
        apply_response_headers(request, response, auth_ctx, cache_status)
        return payload

    _handler.__name__ = f"get_medicine_{child_kind}"
    router.add_api_route(f"/{{identifier}}/{path_suffix}", _handler, methods=["GET"])


for _suffix, _kind in (
    ("ingredients", "ingredients"),
    ("uses", "uses"),
    ("warnings", "warnings"),
    ("side-effects", "side_effects"),
    ("drug-interactions", "drug_interactions"),
    ("food-interactions", "food_interactions"),
    ("images", "images"),
):
    _register_child_route(_suffix, _kind)
