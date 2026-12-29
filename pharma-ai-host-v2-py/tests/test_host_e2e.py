"""End-to-end host tests: real stdio MCP child spawn + tool calling + Web UI + security headers + RBAC."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import sys
import threading
import time
from types import SimpleNamespace
from typing import Any

from fastapi.testclient import TestClient
import pytest
import uvicorn

from app.config import load_config
from app.mcp_bridge import McpToolBridge
from app.web import create_app

_MCP_V2_DIR = Path(__file__).resolve().parents[2] / "pharma-mcp-server-v2-py"
_REST_API_DIR = Path(__file__).resolve().parents[2] / "pharma-rest-api-py"
_CORE_DIR = Path(__file__).resolve().parents[2] / "pharma-intelligence-core"
for _p in (str(_REST_API_DIR), str(_CORE_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)


class _FakeGeminiClient:
    """Deterministic async Gemini double driving multi-turn tool calls without needing a live API key."""

    def __init__(self) -> None:
        self.seen_system_instructions: list[str] = []
        self._step = 0
        self.aio = self

    @property
    def models(self):
        return self

    async def generate_content(self, *, model: str, contents: Any, config: Any) -> Any:
        self.seen_system_instructions.append(str(getattr(config, "system_instruction", "")))
        self._step += 1
        usage = SimpleNamespace(prompt_token_count=40, candidates_token_count=20, total_token_count=60)
        if self._step == 1:
            fc = SimpleNamespace(
                id="call-1",
                name="search_medicines",
                args={"q": "Dolo", "sources": ["abdm", "hospital"]},
            )
            return SimpleNamespace(
                text=None,
                function_calls=[fc],
                candidates=[SimpleNamespace(content={"role": "model", "parts": [{"text": "calling search"}]})],
                usage_metadata=usage,
            )
        return SimpleNamespace(
            text="Found Dolo 650 Tablet (ABDM SCTID 372665008123456789, INR 33.60) in hospital formulary.",
            function_calls=[],
            candidates=[SimpleNamespace(content={"role": "model", "parts": [{"text": "done"}]})],
            usage_metadata=usage,
        )

    async def aclose(self) -> None:
        return None


def _import_rest_api_symbols():
    saved_app = {k: v for k, v in list(sys.modules.items()) if k == "app" or k.startswith("app.")}
    saved_tests = {k: v for k, v in list(sys.modules.items()) if k == "tests" or k.startswith("tests.")}
    for k in list(saved_app) + list(saved_tests):
        sys.modules.pop(k, None)
    sys.path.insert(0, str(_CORE_DIR))
    sys.path.insert(0, str(_REST_API_DIR))
    try:
        from pharma_core.cache import RedisCacheManager
        from pharma_core.rate_limit import RateLimiter
        from app.config import load_config as load_rest_cfg  # type: ignore[import-not-found]
        from app.main import create_app as create_rest_app  # type: ignore[import-not-found]
        from tests.fakes import FakeGoldV2Repository, FakeRedis, TENANT_A  # type: ignore[import-not-found]
        return RedisCacheManager, RateLimiter, load_rest_cfg, create_rest_app, FakeGoldV2Repository, FakeRedis, TENANT_A
    finally:
        for k in list(sys.modules):
            if k == "app" or k.startswith("app.") or k == "tests" or k.startswith("tests."):
                sys.modules.pop(k, None)
        sys.modules.update(saved_app)
        sys.modules.update(saved_tests)


def _start_ephemeral_rest_server(jwt_secret: str):
    RedisCacheManager, RateLimiter, load_rest_cfg, create_rest_app, FakeGoldV2Repository, FakeRedis, TENANT_A = (
        _import_rest_api_symbols()
    )

    rest_cfg = load_rest_cfg(
        {
            "AUTH_REQUIRED": "true",
            "JWT_SECRET": jwt_secret,
            "JWT_ISSUER": "pharma-mcp-server-v2",
            "JWT_AUDIENCE": "pharma-rest-api",
            "REDIS_ENABLED": "true",
        }
    )
    redis_double = FakeRedis()
    rest_app = create_rest_app(
        rest_cfg,
        repo=FakeGoldV2Repository(),  # type: ignore[arg-type]
        cache=RedisCacheManager(redis_double),
        rate_limiter=RateLimiter(200, 60000, redis_client=redis_double),
    )

    import socket
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()

    server = uvicorn.Server(uvicorn.Config(rest_app, host="127.0.0.1", port=port, log_level="error"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 5.0
    while not server.started and time.monotonic() < deadline:
        time.sleep(0.05)
    return server, thread, port, TENANT_A


def test_full_stack_host_stdio_mcp_to_rest_api() -> None:
    """Verify Host Web API -> Scrubbed Stdio MCP Server v2 -> JWT-Authenticated REST API -> FakeGoldV2 end-to-end."""
    jwt_secret = "live-stack-jwt-secret-at-least-32-chars!!"
    rest_srv, rest_thread, port, TENANT_A = _start_ephemeral_rest_server(jwt_secret)
    try:
        host_cfg = load_config(
            {
                "GEMINI_API_KEY": "fake-gemini-key-for-test",
                "MCP_TRANSPORT": "stdio",
                "MCP_STDIO_COMMAND": sys.executable,
                "MCP_STDIO_ARGS": "-m app.main",
                "MCP_STDIO_CWD": str(_MCP_V2_DIR),
                "APP_API_KEYS": "ui-client-key-123",
                "RATE_LIMIT_MAX": "20",
            }
        )
        bridge = McpToolBridge(
            host_cfg,
            subprocess_env_overrides={
                "PHARMA_API_BASE_URL": f"http://127.0.0.1:{port}/v1",
                "PHARMA_API_AUTH_MODE": "jwt",
                "PHARMA_API_JWT_SECRET": jwt_secret,
                "PHARMA_API_TENANT_ID": TENANT_A,
                "PHARMA_API_USER_SUBJECT": "alice@hospital-a.org",
            },
        )
        fake_gemini = _FakeGeminiClient()
        web_app = create_app(host_cfg, bridge=bridge, gemini_client=fake_gemini)

        with TestClient(web_app) as client:
            # 1. Public health + security headers + CSP on Web UI
            r_health = client.get("/health")
            assert r_health.status_code == 200
            assert r_health.json()["mcp_connected"] is True
            assert r_health.json()["tools_loaded"] >= 18
            assert r_health.headers["X-Content-Type-Options"] == "nosniff"
            assert r_health.headers["X-Frame-Options"] == "DENY"

            r_ui = client.get("/")
            assert r_ui.status_code == 200
            assert "Content-Security-Policy" in r_ui.headers

            # 2. Protected routes reject missing API key
            assert client.get("/v1/tools").status_code == 401
            assert client.post("/v1/chat", json={"message": "Dolo"}).status_code == 401

            hdrs = {"x-api-key": "ui-client-key-123"}
            r_tools = client.get("/v1/tools", headers=hdrs)
            assert r_tools.status_code == 200
            assert any(t["name"] == "check_prescription_safety" for t in r_tools.json()["items"])

            # 3. Full round-trip: Web /v1/chat -> FakeGemini -> Real Stdio MCP v2 -> JWT -> Ephemeral REST API
            r_chat = client.post(
                "/v1/chat",
                json={"message": "Find Dolo 650 from ABDM and Hospital", "sources": ["abdm", "hospital"]},
                headers=hdrs,
            )
            assert r_chat.status_code == 200, r_chat.text
            body = r_chat.json()
            assert "372665008123456789" in body["reply"]
            assert body["tool_calls"][0]["tool"] == "search_medicines"
            assert body["tool_calls"][0]["is_error"] is False
            assert "['abdm', 'hospital']" in fake_gemini.seen_system_instructions[0]

            # 4. Session memory & clear
            sid = body["session_id"]
            assert client.get("/v1/sessions", headers=hdrs).json()["items"][0]["session_id"] == sid
            assert client.delete(f"/v1/sessions/{sid}", headers=hdrs).json()["cleared"] is True
    finally:
        rest_srv.should_exit = True
        rest_thread.join(timeout=3)


def _import_mcp_v2_symbols():
    saved_app = {k: v for k, v in list(sys.modules.items()) if k == "app" or k.startswith("app.")}
    for k in list(saved_app):
        sys.modules.pop(k, None)
    sys.path.insert(0, str(_MCP_V2_DIR))
    try:
        from app.config import load_config as load_mcp_cfg  # type: ignore[import-not-found]
        from app.mcp_server import create_http_app, create_mcp_server  # type: ignore[import-not-found]
        from app.rest_client import PharmaRestApiClient  # type: ignore[import-not-found]
        return load_mcp_cfg, create_mcp_server, create_http_app, PharmaRestApiClient
    finally:
        for k in list(sys.modules):
            if k == "app" or k.startswith("app."):
                sys.modules.pop(k, None)
        sys.modules.update(saved_app)


def test_host_streamable_http_bridge_with_jwt_and_tool_call() -> None:
    """Verify Host -> Streamable HTTP MCP v2 (HS256 JWT) -> Ephemeral REST API (HS256 JWT) end-to-end."""
    import asyncio
    import socket

    upstream_jwt_secret = "live-stack-jwt-secret-at-least-32-chars!!"
    mcp_http_jwt_secret = "host-to-mcp-http-jwt-secret-32-chars-min!"
    rest_srv, rest_thread, rest_port, TENANT_A = _start_ephemeral_rest_server(upstream_jwt_secret)

    load_mcp_cfg, create_mcp_server, create_http_app, PharmaRestApiClient = _import_mcp_v2_symbols()
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    mcp_port = sock.getsockname()[1]
    sock.close()

    mcp_cfg = load_mcp_cfg(
        {
            "MCP_TRANSPORT": "streamable-http",
            "MCP_HTTP_HOST": "127.0.0.1",
            "MCP_HTTP_PORT": str(mcp_port),
            "MCP_HTTP_JWT_SECRET": mcp_http_jwt_secret,
            "MCP_HTTP_JWT_ISSUER": "pharma-ai-host",
            "MCP_HTTP_JWT_AUDIENCE": "pharma-mcp-server",
            "PHARMA_API_BASE_URL": f"http://127.0.0.1:{rest_port}/v1",
            "PHARMA_API_AUTH_MODE": "jwt",
            "PHARMA_API_JWT_SECRET": upstream_jwt_secret,
            "PHARMA_API_TENANT_ID": TENANT_A,
            "PHARMA_API_USER_SUBJECT": "alice@hospital-a.org",
        }
    )
    rest_client = PharmaRestApiClient(mcp_cfg)
    mcp = create_mcp_server(mcp_cfg, rest_client)
    mcp_http_app = create_http_app(mcp_cfg, rest_client, mcp)
    mcp_srv = uvicorn.Server(uvicorn.Config(mcp_http_app, host="127.0.0.1", port=mcp_port, log_level="error"))
    mcp_thread = threading.Thread(target=mcp_srv.run, daemon=True)
    mcp_thread.start()
    deadline = time.monotonic() + 5.0
    while not mcp_srv.started and time.monotonic() < deadline:
        time.sleep(0.05)

    try:
        host_cfg = load_config(
            {
                "GEMINI_API_KEY": "fake-gemini-key-for-test",
                "MCP_TRANSPORT": "http",
                "MCP_HTTP_URL": f"http://127.0.0.1:{mcp_port}/mcp",
                "MCP_HTTP_JWT_SECRET": mcp_http_jwt_secret,
                "MCP_HTTP_JWT_ISSUER": "pharma-ai-host",
                "MCP_HTTP_JWT_AUDIENCE": "pharma-mcp-server",
            }
        )

        async def _exercise() -> dict[str, Any]:
            bridge = McpToolBridge(host_cfg)
            await bridge.connect()
            try:
                assert bridge.is_connected is True
                payload, is_err = await bridge.call_tool("search_medicines", {"q": "Dolo", "sources": ["abdm"]})
                assert is_err is False
                return payload
            finally:
                await bridge.close()

        res = asyncio.run(_exercise())
        assert res["sources_filter"] == ["abdm"]
        assert res["items"][0]["abdm_generic_sctid"] == "372665008123456789"
    finally:
        mcp_srv.should_exit = True
        mcp_thread.join(timeout=3)
        rest_srv.should_exit = True
        rest_thread.join(timeout=3)
