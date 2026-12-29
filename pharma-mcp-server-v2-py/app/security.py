"""Security primitives: secret scrubbing, short-lived M2M JWT minting, and Streamable HTTP auth middleware."""

from __future__ import annotations

from contextvars import ContextVar
from datetime import datetime, timezone
import hmac
import json
import logging
import sys
import time
from typing import Any
import uuid

import jwt
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse

from app.config import McpV2Config

_SENSITIVE_KEYS = frozenset(
    {
        "authorization",
        "x-api-key",
        "api_key",
        "apikey",
        "token",
        "bearer",
        "secret",
        "jwt_secret",
        "password",
        "client_secret",
        "cookie",
        "set-cookie",
    }
)


def scrub_sensitive(value: Any) -> Any:
    """Recursively redact secrets/tokens before emitting structured logs or error details."""
    if isinstance(value, dict):
        return {
            k: ("[REDACTED]" if str(k).strip().lower() in _SENSITIVE_KEYS else scrub_sensitive(v))
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [scrub_sensitive(v) for v in value]
    if isinstance(value, str) and value.lower().startswith("bearer "):
        return "Bearer [REDACTED]"
    return value


def get_stderr_audit_logger() -> logging.Logger:
    """Configure JSON audit logger strictly on stderr so stdout stays pure for MCP stdio JSON-RPC."""
    logger = logging.getLogger("pharma.mcp.v2.audit")
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(logging.Formatter("%(message)s"))
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logger


_CALLER_CLAIMS: ContextVar[dict[str, Any] | None] = ContextVar("pharma_mcp_caller_claims", default=None)


class ShortLivedJwtProvider:
    """Mints short-lived HS256 JWTs for upstream pharma-rest-api-py authentication without static leaks."""

    def __init__(self, config: McpV2Config) -> None:
        self._cfg = config
        self._cached_tokens: dict[tuple[str, str, str, tuple[str, ...]], tuple[str, float]] = {}

    def get_token(self) -> str:
        if not self._cfg.api_jwt_secret:
            raise RuntimeError("PHARMA_API_JWT_SECRET is not configured for JWT auth mode.")

        caller = _CALLER_CLAIMS.get() or {}
        if caller and not caller.get("tenant_id") and not caller.get("is_service"):
            raise RuntimeError("User-scoped request is missing a validated tenant_id claim.")
        if caller.get("tenant_id"):
            sub = str(caller.get("sub") or self._cfg.api_user_subject)
            tenant_id = str(caller["tenant_id"])
            role = str(caller.get("role") or self._cfg.api_role)
            scopes = list(caller.get("scopes") or self._cfg.api_scopes)
        else:
            sub = self._cfg.api_user_subject
            tenant_id = str(self._cfg.api_tenant_id or "")
            role = self._cfg.api_role
            scopes = list(self._cfg.api_scopes)

        if not tenant_id:
            raise RuntimeError("PHARMA_API_TENANT_ID is required when minting upstream M2M JWTs.")

        now = time.time()
        cache_key = (sub, tenant_id, role, tuple(sorted(scopes)))
        cached = self._cached_tokens.get(cache_key)
        if cached and now < (cached[1] - 10.0):
            return cached[0]

        iat = int(now)
        exp = iat + int(self._cfg.api_jwt_ttl_sec)
        claims = {
            "iss": self._cfg.api_jwt_issuer,
            "aud": self._cfg.api_jwt_audience,
            "sub": sub,
            "tenant_id": tenant_id,
            "role": role,
            "scopes": scopes,
            "iat": iat,
            "exp": exp,
            "jti": str(uuid.uuid4()),
        }
        token = jwt.encode(claims, self._cfg.api_jwt_secret, algorithm="HS256")
        self._cached_tokens[cache_key] = (token, float(exp))
        return token


class McpHttpSecurityMiddleware(BaseHTTPMiddleware):
    """Enforces constant-time Bearer / JWT auth on Streamable HTTP and applies HTTP security headers."""

    def __init__(self, app: Any, *, config: McpV2Config) -> None:
        super().__init__(app)
        self._cfg = config

    def _authenticate(self, auth_header: str) -> tuple[bool, dict[str, Any] | None]:
        parts = auth_header.strip().split(None, 1)
        if len(parts) != 2 or parts[0].lower() != "bearer":
            return False, None
        token = parts[1].strip()
        if not token:
            return False, None

        if self._cfg.http_auth_token:
            if hmac.compare_digest(token.encode("utf-8"), self._cfg.http_auth_token.encode("utf-8")):
                return True, None

        if self._cfg.http_jwt_secret:
            try:
                decoded = jwt.decode(
                    token,
                    self._cfg.http_jwt_secret,
                    algorithms=["HS256"],
                    audience=self._cfg.http_jwt_audience,
                    issuer=self._cfg.http_jwt_issuer,
                    options={"require": ["exp", "iat", "iss", "aud", "sub"]},
                )
                claims: dict[str, Any] = {"sub": str(decoded["sub"])}
                is_service = decoded.get("token_use") == "service" or claims["sub"] == "pharma-ai-host"
                claims["is_service"] = is_service
                if not decoded.get("tenant_id") and not is_service:
                    # User-scoped JWTs without a tenant_id claim must fail closed.
                    return False, None
                if decoded.get("tenant_id"):
                    claims["tenant_id"] = str(decoded["tenant_id"])
                if decoded.get("role"):
                    req_role = str(decoded["role"]).strip().lower()
                    if req_role not in {"reader", "analyst", "admin"}:
                        return False, None
                    claims["role"] = req_role
                if isinstance(decoded.get("scopes"), list):
                    allowed_scopes = set(self._cfg.api_scopes)
                    claims["scopes"] = [str(s) for s in decoded["scopes"] if s and str(s) in allowed_scopes]
                return True, claims
            except jwt.PyJWTError:
                return False, None

        return False, None

    async def dispatch(self, request: Request, call_next: Any):
        path = request.url.path
        caller_claims: dict[str, Any] | None = None
        if self._cfg.http_require_auth and path != "/health":
            auth = request.headers.get("authorization") or ""
            ok, caller_claims = self._authenticate(auth)
            if not ok:
                audit = get_stderr_audit_logger()
                audit.warning(
                    json.dumps(
                        {
                            "ts": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                            "event": "mcp_http_auth_denied",
                            "path": path,
                        }
                    )
                )
                return JSONResponse(
                    {"error": "unauthorized", "message": "Valid Bearer token or JWT required."},
                    status_code=401,
                    headers={"WWW-Authenticate": "Bearer", "Cache-Control": "no-store"},
                )

        tok = _CALLER_CLAIMS.set(caller_claims)
        try:
            response = await call_next(request)
        finally:
            _CALLER_CLAIMS.reset(tok)
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "DENY")
        response.headers.setdefault("Referrer-Policy", "no-referrer")
        response.headers["Cache-Control"] = "no-store"
        return response
