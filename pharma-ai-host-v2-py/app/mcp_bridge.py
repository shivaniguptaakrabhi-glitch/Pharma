"""Hardened MCP v2 ClientSession bridge: scrubbed stdio env, JWT/Bearer Streamable HTTP, and Gemini schema export."""

from __future__ import annotations

from contextlib import AsyncExitStack
import json
import os
import ssl
import time
from typing import Any, Mapping
from urllib.parse import urlparse
import uuid

from google.genai import types
import httpx
import jwt
from mcp.client.session import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client
from mcp.client.streamable_http import streamable_http_client

from app.config import HostConfig

_ALLOWED_SCHEMA_KEYS = {
    "type",
    "description",
    "enum",
    "items",
    "properties",
    "required",
    "minimum",
    "maximum",
    "minLength",
    "maxLength",
    "pattern",
}

_OS_SAFE_ENV_KEYS = (
    "PATH",
    "SYSTEMROOT",
    "COMSPEC",
    "PATHEXT",
    "TEMP",
    "TMP",
    "LOCALAPPDATA",
    "USERPROFILE",
    "HOME",
    "LANG",
    "LC_ALL",
    "PYTHONPATH",
    "PYTHONUTF8",
)


def build_scrubbed_subprocess_env(base_env: Mapping[str, str] | None = None) -> dict[str, str]:
    """Allowlist-only env for stdio MCP subprocess so GEMINI_API_KEY and APP_API_KEYS never leak."""
    src = base_env if base_env is not None else os.environ
    cleaned: dict[str, str] = {}
    for k in _OS_SAFE_ENV_KEYS:
        if k in src and src[k]:
            cleaned[k] = src[k]
    for k, v in src.items():
        if k.startswith(("PHARMA_API_", "MCP_")) and v:
            cleaned[k] = v
    return cleaned


def _simplify_schema_node(node: Any) -> dict[str, Any]:
    """Flatten Pydantic v2 JSON Schema (e.g. anyOf[..., null]) cleanly for Gemini FunctionDeclaration."""
    if not isinstance(node, dict):
        return {"type": "string"}

    working = dict(node)
    if "anyOf" in working and isinstance(working["anyOf"], list):
        non_null = [
            branch
            for branch in working["anyOf"]
            if not (isinstance(branch, dict) and branch.get("type") == "null")
        ]
        chosen = dict(non_null[0]) if non_null and isinstance(non_null[0], dict) else {"type": "string"}
        if "description" in working and "description" not in chosen:
            chosen["description"] = working["description"]
        working = chosen

    out: dict[str, Any] = {}
    for k, v in working.items():
        if k not in _ALLOWED_SCHEMA_KEYS:
            continue
        if k == "properties" and isinstance(v, dict):
            out["properties"] = {pk: _simplify_schema_node(pv) for pk, pv in v.items()}
        elif k == "items":
            out["items"] = _simplify_schema_node(v)
        else:
            out[k] = v

    out.setdefault("type", "object" if "properties" in out else "string")
    return out


def sanitize_tool_schema(schema: dict[str, Any] | None) -> dict[str, Any]:
    if not schema or not isinstance(schema, dict):
        return {"type": "object", "properties": {}}
    cleaned = _simplify_schema_node(schema)
    cleaned["type"] = "object"
    cleaned.setdefault("properties", {})
    return cleaned


class McpToolBridge:
    """Async MCP v2 ClientSession manager connecting securely over stdio or authenticated Streamable HTTP."""

    def __init__(
        self,
        config: HostConfig,
        *,
        subprocess_env_overrides: Mapping[str, str] | None = None,
    ) -> None:
        self._config = config
        self._env_overrides = dict(subprocess_env_overrides or {})
        self._stack: AsyncExitStack | None = None
        self._session: ClientSession | None = None
        self._tools_by_name: dict[str, dict[str, Any]] = {}
        self._gemini_tools: list[types.Tool] = []

    @property
    def is_connected(self) -> bool:
        return self._session is not None

    @property
    def gemini_tools(self) -> list[types.Tool]:
        return list(self._gemini_tools)

    @property
    def tool_catalog(self) -> list[dict[str, Any]]:
        return list(self._tools_by_name.values())

    def _build_http_auth(self) -> httpx.Auth | None:
        cfg = self._config
        if not cfg.mcp_http_jwt_secret and not cfg.mcp_http_auth_token:
            return None

        class _BearerOrJwtAuth(httpx.Auth):
            def auth_flow(self, request: httpx.Request):
                if cfg.mcp_http_jwt_secret:
                    now = int(time.time())
                    tok = jwt.encode(
                        {
                            "iss": cfg.mcp_http_jwt_issuer,
                            "aud": cfg.mcp_http_jwt_audience,
                            "sub": "pharma-ai-host",
                            "iat": now,
                            "exp": now + 60,
                            "jti": str(uuid.uuid4()),
                        },
                        cfg.mcp_http_jwt_secret,
                        algorithm="HS256",
                    )
                    request.headers["Authorization"] = f"Bearer {tok}"
                elif cfg.mcp_http_auth_token:
                    request.headers["Authorization"] = f"Bearer {cfg.mcp_http_auth_token}"
                yield request

        return _BearerOrJwtAuth()

    async def connect(self) -> None:
        if self._session is not None:
            return

        stack = AsyncExitStack()
        try:
            if self._config.mcp_transport == "http":
                parsed_host = (urlparse(self._config.mcp_http_url).hostname or "").lower()
                is_loopback = parsed_host in {"127.0.0.1", "localhost", "::1"}
                verify_ssl: ssl.SSLContext | bool = (
                    ssl.create_default_context(cafile=self._config.mcp_http_ca_cert_path)
                    if self._config.mcp_http_ca_cert_path
                    else True
                )
                http_client = await stack.enter_async_context(
                    httpx.AsyncClient(
                        auth=self._build_http_auth(),
                        timeout=httpx.Timeout(self._config.mcp_http_timeout_sec),
                        verify=verify_ssl,
                        follow_redirects=False,
                        trust_env=not is_loopback,
                    )
                )
                read_stream, write_stream, _ = await stack.enter_async_context(
                    streamable_http_client(
                        self._config.mcp_http_url,
                        http_client=http_client,
                    )
                )
            else:
                server_env = build_scrubbed_subprocess_env()
                server_env.update(self._env_overrides)
                params = StdioServerParameters(
                    command=self._config.mcp_stdio_command,
                    args=list(self._config.mcp_stdio_args),
                    cwd=self._config.mcp_stdio_cwd,
                    env=server_env,
                )
                read_stream, write_stream = await stack.enter_async_context(stdio_client(params))

            session = await stack.enter_async_context(ClientSession(read_stream, write_stream))
            await session.initialize()
            listed = await session.list_tools()

            self._stack = stack
            self._session = session
            self._tools_by_name = {}
            declarations: list[types.FunctionDeclaration] = []

            for tool in listed.tools:
                raw_schema = getattr(tool, "input_schema", None) or getattr(tool, "inputSchema", None)
                schema = sanitize_tool_schema(raw_schema)
                meta = {
                    "name": tool.name,
                    "title": getattr(tool, "title", None) or tool.name,
                    "description": tool.description or "",
                    "input_schema": schema,
                }
                self._tools_by_name[tool.name] = meta
                declarations.append(
                    types.FunctionDeclaration(
                        name=tool.name,
                        description=tool.description or f"Execute MCP tool {tool.name}",
                        parameters_json_schema=schema,
                    )
                )

            self._gemini_tools = [types.Tool(function_declarations=declarations)] if declarations else []
        except Exception:
            await stack.aclose()
            self._stack = None
            self._session = None
            raise

    async def close(self) -> None:
        if self._stack is not None:
            await self._stack.aclose()
        self._stack = None
        self._session = None

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        if self._session is None:
            raise RuntimeError("McpToolBridge is not connected.")
        if name not in self._tools_by_name:
            return {"error": f"Unknown tool '{name}'."}, True

        try:
            result = await self._session.call_tool(name, arguments)
            is_err = bool(getattr(result, "isError", False) or getattr(result, "is_error", False))
            structured = getattr(result, "structuredContent", None)
            if structured is None:
                structured = getattr(result, "structured_content", None)

            if structured is not None and not is_err:
                payload: dict[str, Any] = structured if isinstance(structured, dict) else {"result": structured}
            else:
                parts = [
                    getattr(item, "text", str(item))
                    for item in (getattr(result, "content", None) or [])
                ]
                text = "\n".join(p for p in parts if p) or ("{}" if not is_err else "Tool failed")
                payload = {"error": text} if is_err else {"result": text}

            limit = self._config.max_tool_output_chars
            serialized = json.dumps(payload, ensure_ascii=False)
            if len(serialized) > limit:
                payload = {
                    "truncated": True,
                    "original_length": len(serialized),
                    "preview": serialized[: limit - 200],
                }
            return payload, is_err
        except Exception as exc:
            return {"error": f"MCP invocation failed for '{name}': {exc}"}, True
