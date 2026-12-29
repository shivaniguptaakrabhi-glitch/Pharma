"""Shared route dependencies for authentication, RBAC, rate limiting, and validation."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, TypeVar

from fastapi import Depends, Request, Response
from pydantic import BaseModel, ValidationError as PydanticValidationError

from app.auth import AuthPrincipal, authenticate_headers, authorize_principal
from app.config import Role
from app.errors import ValidationError, format_pydantic_error
from app.service import PharmaRestService

TModel = TypeVar("TModel", bound=BaseModel)


@dataclass(frozen=True)
class AuthContext:
    principal: AuthPrincipal
    rate_headers: dict[str, str]


def require_auth(
    required_role: Role = "reader",
    required_scope: str | None = "pharma:read",
) -> Callable[[Request], AuthContext]:
    """Build a FastAPI dependency enforcing authentication, RBAC, tenant binding, and rate limits."""

    def _dependency(request: Request) -> AuthContext:
        config = request.app.state.config
        rate_limiter = request.app.state.rate_limiter
        svc = getattr(request.app.state, "service", None)
        try:
            principal, hdr_req_id = authenticate_headers(request.headers, config, allow_anonymous=False)
            request.state.principal = principal
            if hdr_req_id and not getattr(request.state, "request_id", None):
                request.state.request_id = hdr_req_id

            authorize_principal(principal, required_role, required_scope)
        except Exception:
            if svc is not None and hasattr(svc, "engine") and hasattr(svc.engine, "metrics"):
                svc.engine.metrics.record_auth_denial()
            raise

        rl_key = f"t:{principal.tenant_id or 'global'}:u:{principal.sub}"
        rate_headers = rate_limiter.check_or_raise(rl_key)
        request.state.rate_headers = rate_headers
        return AuthContext(principal=principal, rate_headers=rate_headers)

    return _dependency


def get_service(request: Request) -> PharmaRestService:
    return request.app.state.service


def validate_input(model_cls: type[TModel], **kwargs: Any) -> TModel:
    try:
        return model_cls(**kwargs)
    except PydanticValidationError as exc:
        raise ValidationError(format_pydantic_error(exc)) from exc


def apply_response_headers(
    request: Request,
    response: Response,
    auth_ctx: AuthContext,
    cache_status: str = "BYPASS",
) -> None:
    response.headers["Cache-Control"] = "no-store"
    response.headers["X-Cache"] = cache_status
    for k, v in auth_ctx.rate_headers.items():
        response.headers[k] = v
    request.state.cache_status = cache_status
