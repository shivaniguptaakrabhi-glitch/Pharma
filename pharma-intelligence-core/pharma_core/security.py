"""Constant-time API key authentication, HS256 Bearer JWT verification, tenant binding, and RBAC."""

from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import hmac
from typing import Mapping
from uuid import UUID

import jwt

from pharma_core.context import ApiKeyEntry, CoreConfig, RequestContext, Role
from pharma_core.errors import PermissionDeniedError, UnauthenticatedError

ROLE_RANK: dict[Role, int] = {
    "reader": 1,
    "analyst": 2,
    "admin": 3,
}


@dataclass(frozen=True)
class AuthPrincipal:
    sub: str
    tenant_id: str | None
    role: Role
    scopes: tuple[str, ...] = field(default_factory=tuple)
    auth_method: str = "none"

    def to_context(self, request_id: str | None = None) -> RequestContext:
        if not self.tenant_id:
            raise UnauthenticatedError("Tenant context is required.")
        return RequestContext(
            tenant_id=self.tenant_id,
            user_subject=self.sub,
            role=self.role,
            scopes=self.scopes,
            auth_method=self.auth_method,
            request_id=request_id,
        )


def _sha256(value: str) -> bytes:
    return hashlib.sha256(value.encode("utf-8")).digest()


def _parse_role(raw: object) -> Role:
    role = str(raw or "reader").strip().lower()
    if role in ("reader", "analyst", "admin"):
        return role  # type: ignore[return-value]
    return "reader"


def _parse_uuid_strict(raw: str | None, field_name: str) -> str:
    s = str(raw or "").strip()
    if not s:
        raise UnauthenticatedError(f"Missing required {field_name}.")
    try:
        return str(UUID(s))
    except ValueError as exc:
        raise UnauthenticatedError(f"Invalid {field_name} UUID.") from exc


def _constant_time_api_key_lookup(
    candidate: str,
    api_keys: Mapping[str, ApiKeyEntry],
) -> tuple[ApiKeyEntry, str] | None:
    cand_digest = _sha256(candidate)
    matched: tuple[ApiKeyEntry, str] | None = None
    for configured_key, entry in api_keys.items():
        digest = _sha256(configured_key)
        if hmac.compare_digest(cand_digest, digest):
            matched = (entry, digest.hex()[:8])
    return matched


def _normalized_headers(headers: Mapping[str, str]) -> dict[str, str]:
    return {str(k).lower(): str(v) for k, v in headers.items()}


def authenticate_headers(
    raw_headers: Mapping[str, str],
    config: CoreConfig,
    *,
    allow_anonymous: bool = False,
) -> tuple[AuthPrincipal, str | None]:
    """Authenticate caller from Authorization Bearer JWT or X-API-Key headers."""
    hdrs = _normalized_headers(raw_headers)
    req_id = hdrs.get("x-request-id", "").strip() or None
    auth_header = hdrs.get("authorization", "").strip()
    api_key = hdrs.get("x-api-key", "").strip()

    if auth_header:
        parts = auth_header.split(None, 1)
        if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
            raise UnauthenticatedError("Malformed Authorization header; expected 'Bearer <token>'.")
        if not config.jwt_secret:
            raise UnauthenticatedError("JWT authentication is not enabled on this server.")
        token = parts[1].strip()
        try:
            options = {"verify_signature": True, "verify_exp": True, "require": ["exp", "sub"]}
            decode_kwargs: dict[str, object] = {
                "algorithms": ["HS256"],
                "options": options,
                "leeway": config.jwt_leeway_sec,
            }
            if config.jwt_issuer:
                decode_kwargs["issuer"] = config.jwt_issuer
            if config.jwt_audience:
                decode_kwargs["audience"] = config.jwt_audience
            decoded = jwt.decode(token, config.jwt_secret, **decode_kwargs)  # type: ignore[arg-type]
        except Exception as exc:
            raise UnauthenticatedError("Invalid or expired JWT token.") from exc

        sub = str(decoded.get("sub") or "").strip()
        if not sub:
            raise UnauthenticatedError("JWT missing 'sub' claim.")
        tenant_id = _parse_uuid_strict(decoded.get("tenant_id"), "JWT tenant_id")

        raw_scopes = decoded.get("scopes")
        if isinstance(raw_scopes, list):
            scopes = tuple(str(s) for s in raw_scopes)
        elif isinstance(decoded.get("scope"), str):
            scopes = tuple(s for s in decoded["scope"].split() if s)
        else:
            scopes = ()

        return (
            AuthPrincipal(
                sub=sub,
                tenant_id=tenant_id,
                role=_parse_role(decoded.get("role")),
                scopes=scopes,
                auth_method="jwt",
            ),
            req_id,
        )

    if api_key:
        found = _constant_time_api_key_lookup(api_key, config.api_keys)
        if not found:
            raise UnauthenticatedError("Invalid API key.")
        entry, prefix = found
        hdr_tenant = hdrs.get("x-tenant-id", "").strip()
        if entry.pinned_tenant_id:
            if hdr_tenant and _parse_uuid_strict(hdr_tenant, "X-Tenant-ID") != entry.pinned_tenant_id:
                raise PermissionDeniedError("API key is not authorized for the requested tenant.")
            tenant_id = entry.pinned_tenant_id
        else:
            tenant_id = _parse_uuid_strict(hdr_tenant, "X-Tenant-ID")
        user_sub = (
            (hdrs.get("x-user-subject", "").strip() or f"api-key:{prefix}")
            if entry.allow_subject_delegation
            else f"api-key:{prefix}"
        )
        return (
            AuthPrincipal(
                sub=user_sub,
                tenant_id=tenant_id,
                role=entry.role,
                scopes=(),
                auth_method="api_key",
            ),
            req_id,
        )

    if allow_anonymous:
        return AuthPrincipal(sub="anonymous", tenant_id=None, role="reader", scopes=(), auth_method="none"), req_id

    if not config.auth_required:
        hdr_tenant = hdrs.get("x-tenant-id", "").strip()
        tenant_id = _parse_uuid_strict(hdr_tenant, "X-Tenant-ID") if hdr_tenant else None
        user_sub = "anonymous"
        return AuthPrincipal(sub=user_sub, tenant_id=tenant_id, role="reader", scopes=(), auth_method="none"), req_id

    raise UnauthenticatedError("Missing authentication credentials (Authorization Bearer JWT or X-API-Key).")


def authorize_principal(
    principal: AuthPrincipal,
    required_role: Role,
    required_scope: str | None = None,
) -> None:
    """Enforce role hierarchy, tenant binding, and strict JWT scope requirements."""
    if not principal.tenant_id:
        raise UnauthenticatedError("Tenant context is required.")
    if ROLE_RANK[principal.role] < ROLE_RANK[required_role]:
        raise PermissionDeniedError(
            f"Role '{principal.role}' is not authorized; requires '{required_role}'."
        )
    if (
        required_scope
        and principal.auth_method == "jwt"
        and required_scope not in principal.scopes
        and "*" not in principal.scopes
    ):
        raise PermissionDeniedError(f"Token missing required scope '{required_scope}'.")
