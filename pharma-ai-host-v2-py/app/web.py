"""FastAPI Host Web UI & REST API connecting Google Gemini to pharma-mcp-server-v2-py."""

from __future__ import annotations

from contextlib import asynccontextmanager
import hmac
from pathlib import Path
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import HTMLResponse
from google.genai.errors import APIError
from pydantic import BaseModel, Field

from app.agent import PharmaAssistantAgent, ToolBridgeProtocol
from app.config import HostConfig, load_config
from app.mcp_bridge import McpToolBridge
from app.session_store import FixedWindowRateLimiter, SessionStore


class ChatRequest(BaseModel):
    message: str = Field(..., min_length=1, max_length=4000, description="Clinical/pharmacy query")
    session_id: str | None = Field(default=None, max_length=128)
    sources: list[str] = Field(default_factory=list, max_length=3, description="Optional source scopes: abdm, tata_1mg, hospital")
    include_trace: bool = Field(default=True)


class ToolCallTraceOut(BaseModel):
    tool: str
    arguments: dict[str, Any]
    duration_ms: float
    is_error: bool


class ChatResponse(BaseModel):
    session_id: str
    reply: str
    model: str
    tool_calls: list[ToolCallTraceOut] = Field(default_factory=list)
    usage: dict[str, int] = Field(default_factory=dict)


def create_app(
    config: HostConfig | None = None,
    *,
    bridge: ToolBridgeProtocol | None = None,
    gemini_client: Any | None = None,
) -> FastAPI:
    cfg = config or load_config()
    sessions = SessionStore(
        ttl_sec=cfg.session_ttl_sec,
        max_messages=cfg.session_max_messages,
        max_sessions=cfg.session_max_threads,
        db_path=cfg.session_db_path,
    )
    limiter = FixedWindowRateLimiter(cfg.rate_limit_max, cfg.rate_limit_window_ms)
    mcp_bridge: ToolBridgeProtocol = bridge or McpToolBridge(cfg)
    agent = PharmaAssistantAgent(
        config=cfg,
        bridge=mcp_bridge,
        sessions=sessions,
        gemini_client=gemini_client,
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        await mcp_bridge.connect()
        try:
            yield
        finally:
            await agent.close()
            await mcp_bridge.close()

    api = FastAPI(
        title="Pharma Gold v2 AI Clinical Assistant",
        version="2.1.0",
        description="Hardened Gemini + MCP v2 Web UI & API backed by Gold v2 REST catalog and clinical rules.",
        lifespan=lifespan,
    )

    @api.middleware("http")
    async def _security_headers(request: Request, call_next: Any):
        response = await call_next(request)
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "DENY")
        response.headers.setdefault("Referrer-Policy", "no-referrer")
        response.headers.setdefault("Cache-Control", "no-store")
        if request.url.path == "/":
            response.headers.setdefault(
                "Content-Security-Policy",
                "default-src 'self'; script-src 'unsafe-inline' 'self'; style-src 'unsafe-inline' 'self'; object-src 'none'; frame-ancestors 'none'",
            )
        return response

    def _require_auth_and_rate_limit(
        request: Request,
        x_api_key: str | None = Header(default=None, alias="x-api-key"),
    ) -> str:
        caller_key = "anonymous"
        if cfg.app_api_keys:
            cand = (x_api_key or "").strip()
            matched_idx = -1
            for idx, configured in enumerate(cfg.app_api_keys):
                if cand and hmac.compare_digest(cand.encode("utf-8"), configured.encode("utf-8")):
                    matched_idx = idx
            if matched_idx < 0:
                raise HTTPException(status_code=401, detail="Invalid or missing x-api-key.")
            caller_key = f"key-{matched_idx}"
        else:
            host = request.client.host if request.client else "unknown"
            caller_key = f"ip:{host}"

        allowed, retry_ms = limiter.allow(caller_key)
        if not allowed:
            retry_sec = max(1, (retry_ms + 999) // 1000)
            raise HTTPException(
                status_code=429,
                detail=f"Rate limit exceeded. Retry after {retry_sec}s.",
                headers={"Retry-After": str(retry_sec)},
            )
        return caller_key

    _ui_path = Path(__file__).resolve().parent / "static" / "index.html"
    _ui_html = _ui_path.read_text(encoding="utf-8") if _ui_path.is_file() else "<h1>UI missing</h1>"

    @api.get("/", response_class=HTMLResponse, include_in_schema=False)
    async def chat_ui() -> HTMLResponse:
        return HTMLResponse(content=_ui_html)

    @api.get("/health")
    async def health() -> dict[str, Any]:
        return {
            "status": "ok" if mcp_bridge.is_connected else "degraded",
            "mcp_connected": mcp_bridge.is_connected,
            "mcp_transport": cfg.mcp_transport,
            "tools_loaded": len(mcp_bridge.tool_catalog),
            "gemini_model": cfg.gemini_model,
            "gemini_configured": bool(cfg.gemini_api_key or gemini_client is not None),
            "auth_required": bool(cfg.app_api_keys),
            "active_sessions": sessions.count(),
        }

    @api.get("/v1/tools")
    async def list_tools(_caller: str = Depends(_require_auth_and_rate_limit)) -> dict[str, Any]:
        return {"items": mcp_bridge.tool_catalog}

    @api.post("/v1/chat", response_model=ChatResponse)
    async def chat(
        body: ChatRequest,
        caller: str = Depends(_require_auth_and_rate_limit),
    ) -> ChatResponse:
        try:
            res = await agent.chat(
                message=body.message,
                session_id=body.session_id,
                sources_hint=body.sources,
                owner_id=caller,
            )
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except RuntimeError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        except APIError as exc:
            raise HTTPException(status_code=502, detail=f"Gemini upstream error: {exc}") from exc

        return ChatResponse(
            session_id=res.session_id,
            reply=res.reply,
            model=res.model,
            tool_calls=(
                [
                    ToolCallTraceOut(
                        tool=t.tool,
                        arguments=t.arguments,
                        duration_ms=t.duration_ms,
                        is_error=t.is_error,
                    )
                    for t in res.tool_calls
                ]
                if body.include_trace
                else []
            ),
            usage=res.usage,
        )

    @api.get("/v1/sessions")
    async def list_sessions(caller: str = Depends(_require_auth_and_rate_limit)) -> dict[str, Any]:
        return {
            "items": sessions.list_sessions(limit=cfg.session_max_threads, owner_id=caller),
            "max_threads": cfg.session_max_threads,
        }

    @api.get("/v1/sessions/{session_id}")
    async def get_session(
        session_id: str,
        caller: str = Depends(_require_auth_and_rate_limit),
    ) -> dict[str, Any]:
        history = sessions.get_history(session_id, owner_id=caller)
        if not history:
            raise HTTPException(status_code=404, detail="Session not found or expired.")
        return {"session_id": session_id, "messages": history}

    @api.delete("/v1/sessions/{session_id}")
    async def clear_session(
        session_id: str,
        caller: str = Depends(_require_auth_and_rate_limit),
    ) -> dict[str, Any]:
        deleted = sessions.delete(session_id, owner_id=caller)
        return {"session_id": session_id, "cleared": deleted}

    return api
