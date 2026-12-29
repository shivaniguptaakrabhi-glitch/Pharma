"""HTTP security headers, request IDs, timeout enforcement, exception mapping, and JSON audit logging."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import json
import logging
import time
import uuid

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.errors import GatewayTimeoutError, map_exception_to_http

audit_logger = logging.getLogger("pharma.rest.audit")
app_logger = logging.getLogger(__name__)


def _apply_security_headers(headers: dict[str, str], request_id: str) -> None:
    headers["X-Request-ID"] = request_id
    headers.setdefault("X-Content-Type-Options", "nosniff")
    headers.setdefault("X-Frame-Options", "DENY")
    headers.setdefault("Referrer-Policy", "no-referrer")
    headers.setdefault("Cache-Control", "no-store")


def _error_json_response(request: Request, exc: Exception) -> JSONResponse:
    req_id = getattr(request.state, "request_id", None) or request.headers.get("x-request-id") or str(uuid.uuid4())
    if isinstance(exc, RequestValidationError):
        status_code = 400
        err_code = "invalid_argument"
        parts = [
            f"{'.'.join(str(x) for x in err.get('loc', ()))}: {err.get('msg', 'invalid')}"
            for err in exc.errors()
        ]
        message = "; ".join(parts) or "Invalid request parameters."
        extra_headers: dict[str, str] = {}
    elif isinstance(exc, StarletteHTTPException):
        status_code = exc.status_code
        err_code = "not_found" if status_code == 404 else f"http_{status_code}"
        message = str(exc.detail or "HTTP error")
        extra_headers = dict(exc.headers or {})
    else:
        status_code, err_code, message, extra_headers = map_exception_to_http(exc)

    if status_code >= 500:
        app_logger.exception("Unhandled server error on %s %s (request_id=%s)", request.method, request.url.path, req_id)

    headers: dict[str, str] = dict(extra_headers)
    rate_headers = getattr(request.state, "rate_headers", None)
    if isinstance(rate_headers, dict):
        for k, v in rate_headers.items():
            headers.setdefault(k, v)
    _apply_security_headers(headers, req_id)

    return JSONResponse(
        status_code=status_code,
        content={
            "error": {
                "code": err_code,
                "message": message,
            },
            "request_id": req_id,
        },
        headers=headers,
    )


def register_middleware_and_handlers(app: FastAPI) -> None:
    """Attach HTTP audit logging, request timeouts, security headers, and safe exception mappers."""

    @app.exception_handler(RequestValidationError)
    async def _validation_exc_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
        return _error_json_response(request, exc)

    @app.exception_handler(StarletteHTTPException)
    async def _http_exc_handler(request: Request, exc: StarletteHTTPException) -> JSONResponse:
        return _error_json_response(request, exc)

    @app.exception_handler(Exception)
    async def _unhandled_exc_handler(request: Request, exc: Exception) -> JSONResponse:
        return _error_json_response(request, exc)

    @app.middleware("http")
    async def _security_and_audit_middleware(request: Request, call_next):
        req_id = request.headers.get("x-request-id", "").strip() or str(uuid.uuid4())
        request.state.request_id = req_id
        started_ns = time.monotonic_ns()
        config = request.app.state.config
        timeout_sec = (config.request_timeout_ms / 1000.0) if config.request_timeout_ms > 0 else None

        try:
            coro = call_next(request)
            response = await (asyncio.wait_for(coro, timeout=timeout_sec) if timeout_sec else coro)
        except asyncio.TimeoutError:
            response = _error_json_response(request, GatewayTimeoutError())
        except Exception as exc:
            response = _error_json_response(request, exc)

        resolved_req_id = getattr(request.state, "request_id", None) or req_id
        response.headers["X-Request-ID"] = resolved_req_id
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "DENY")
        response.headers.setdefault("Referrer-Policy", "no-referrer")
        response.headers.setdefault("Cache-Control", "no-store")

        duration_ms = round((time.monotonic_ns() - started_ns) / 1_000_000.0, 2)
        principal = getattr(request.state, "principal", None)
        cache_status = getattr(request.state, "cache_status", None) or response.headers.get("X-Cache") or "BYPASS"

        audit_record = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "service": config.service_name,
            "request_id": resolved_req_id,
            "method": request.method,
            "path": request.url.path,
            "status_code": response.status_code,
            "duration_ms": duration_ms,
            "cache_status": cache_status,
            "principal": getattr(principal, "sub", "anonymous"),
            "tenant_id": getattr(principal, "tenant_id", None),
            "role": getattr(principal, "role", "none"),
            "auth_method": getattr(principal, "auth_method", "none"),
        }
        audit_logger.info(json.dumps(audit_record, separators=(",", ":")))
        return response
