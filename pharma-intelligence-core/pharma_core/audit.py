"""Structured security, entitlement, and execution audit logging shared across REST, MCP, and CLI."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
from typing import Any

from pharma_core.context import RequestContext

core_audit_logger = logging.getLogger("pharma.core.audit")


def emit_core_audit_event(
    ctx: RequestContext,
    *,
    operation: str,
    cache_status: str,
    duration_ms: float,
    outcome: str = "ok",
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Emit structured JSON audit record containing tenant, identity, operation, cache status, and outcome."""
    event: dict[str, Any] = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "request_id": ctx.request_id,
        "tenant_id": ctx.tenant_id,
        "user_subject": ctx.user_subject,
        "role": ctx.role,
        "auth_method": ctx.auth_method,
        "operation": operation,
        "cache_status": cache_status,
        "duration_ms": round(float(duration_ms), 2),
        "outcome": outcome,
    }
    if metadata:
        event["meta"] = metadata
    core_audit_logger.info(json.dumps(event, separators=(",", ":"), default=str))
    return event
