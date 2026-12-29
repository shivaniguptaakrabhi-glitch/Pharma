"""Security primitives: secret scrubbing, short-lived M2M JWT minting, and Streamable HTTP auth middleware."""

from __future__ import annotations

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


class ShortLivedJwtProvider:
    """Mints short-lived HS256 JWTs for upstream pharma-rest-api-py authentication without static leaks."""

    def __init__(self, config: McpV2Config) -> None:
        self._cfg = config
        self._cached_token: str | None = None
        self._expires_at_epoch: float = 0.0

    def get_token(self) -> str:
        if not self._cfg.api_jwt_secret:
            raise RuntimeError("PHARMA_API_JWT_SECRET is not configured for JWT auth mode.")
        if not self._cfg.api_tenant_id:
            raise RuntimeError("PHARMA_API_TENANT_ID is required when minting upstream M2M JWTs.")

        now = time.time()
        # Refresh 10 seconds before expiry
        if self._cached_token and now < (self._expires_at_epoch - 10.0):
            return self._cached_token

        iat = int(now)
        exp = iat + int(self._cfg.api_jwt_ttl_sec)
        claims = {
            "iss": self._cfg.api_jwt_issuer,
            "aud": self._cfg.api_jwt_audience,
            "sub": self._cfg.api_user_subject,
            "tenant_id": self._cfg.api_tenant_id,
            "role": self._cfg.api_role,
            "scopes": list(self._cfg.api_scopes),
            "iat": iat,
            "exp": exp,
            "jti": str(uuid.uuid4()),
        }
        token = jwt.encode(claims, self._cfg.api_jwt_secret, algorithm="HS256")
        self._cached_token = token
        self._expires_at_epoch = float(exp)
        return token


class McpHttpSecurityMiddleware(BaseHTTPMiddleware):
    """Enforces constant-time Bearer / JWT auth on Streamable HTTP and applies HTTP security headers."""

    def __init__(self, app: Any, *, config: McpV2Config) -> None:
        super().__init__(app)
        self._cfg = config

    def _is_authorized(self, auth_header: str) -> bool:
        parts = auth_header.strip().split(None, 1)
        if len(parts) != 2 or parts[0].lower() != "bearer":
            return False
        token = parts[1].strip()
        if not token:
            return False

        if self._cfg.http_auth_token:
            if hmac.compare_digest(token.encode("utf-8"), self._cfg.http_auth_token.encode("utf-8")):
                return True

        if self._cfg.http_jwt_secret:
            try:
                jwt.decode(
                    token,
                    self._cfg.http_jwt_secret,
                    algorithms=["HS256"],
                    audience=self._cfg.http_jwt_audience,
                    issuer=self._cfg.http_jwt_issuer,
                    options={"require": ["exp", "iat", "iss", "aud", "sub"]},
                )
                return True
            except jwt.PyJWTError:
                return False

        return False

    async def dispatch(self, request: Request, call_next: Any):
        path = request.url.path
        if self._cfg.http_require_auth and path != "/health":
            auth = request.headers.get("authorization") or ""
            if not self._is_authorized(auth):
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

        response = await call_next(request)
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "DENY")
        response.headers.setdefault("Referrer-Policy", "no-referrer")
        response.headers["Cache-Control"] = "no-store"
        return response
