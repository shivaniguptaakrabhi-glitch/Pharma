"""Validated security-first configuration for pharma-ai-host-v2-py."""

from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
import shlex
import sys
from typing import Literal, Mapping
from urllib.parse import urlparse

from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[1] / ".env", override=False)

McpTransportMode = Literal["stdio", "http"]
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


def _parse_bool(raw: str | None, default: bool) -> bool:
    if raw is None or raw.strip() == "":
        return default
    v = raw.strip().lower()
    if v in {"1", "true", "yes", "on"}:
        return True
    if v in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"Invalid boolean value: {raw!r}")


def _parse_int(raw: str | None, default: int, min_val: int, max_val: int, name: str) -> int:
    if raw is None or raw.strip() == "":
        return default
    val = int(raw.strip())
    if val < min_val or val > max_val:
        raise ValueError(f"{name} must be between {min_val} and {max_val}, got {val}")
    return val


def _parse_float(raw: str | None, default: float, min_val: float, max_val: float, name: str) -> float:
    if raw is None or raw.strip() == "":
        return default
    val = float(raw.strip())
    if val < min_val or val > max_val:
        raise ValueError(f"{name} must be between {min_val} and {max_val}, got {val}")
    return val


def _parse_keys(raw: str | None) -> tuple[str, ...]:
    if not raw or not raw.strip():
        return ()
    return tuple(k.strip() for k in raw.split(",") if k.strip())


def _default_mcp_paths() -> tuple[str, str]:
    sibling = Path(__file__).resolve().parents[2] / "pharma-mcp-server-v2-py"
    win_py = sibling / ".venv" / "Scripts" / "python.exe"
    posix_py = sibling / ".venv" / "bin" / "python"
    if win_py.is_file():
        return str(win_py), str(sibling)
    if posix_py.is_file():
        return str(posix_py), str(sibling)
    return sys.executable or "python", str(sibling if sibling.is_dir() else Path(__file__).resolve().parents[1])


def _validate_mcp_http_url(raw_url: str, *, allow_insecure_remote: bool) -> str:
    url = raw_url.strip()
    parsed = urlparse(url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"MCP_HTTP_URL must be a valid http/https URL, got {raw_url!r}")
    host = (parsed.hostname or "").lower()
    if parsed.scheme == "http" and host not in _LOOPBACK_HOSTS and not allow_insecure_remote:
        raise ValueError(
            f"Refusing unencrypted plain HTTP MCP_HTTP_URL to '{host}' without MCP_ALLOW_INSECURE_HTTP=true."
        )
    return url


@dataclass(frozen=True)
class HostConfig:
    gemini_api_key: str
    gemini_model: str
    gemini_temperature: float
    gemini_max_tokens: int
    gemini_timeout_sec: float
    max_tool_rounds: int
    max_tool_output_chars: int
    mcp_transport: McpTransportMode
    mcp_http_url: str
    mcp_http_auth_token: str
    mcp_http_jwt_secret: str
    mcp_http_jwt_issuer: str
    mcp_http_jwt_audience: str
    mcp_http_ca_cert_path: str
    mcp_http_timeout_sec: float
    mcp_allow_insecure_http: bool
    mcp_stdio_command: str
    mcp_stdio_args: tuple[str, ...]
    mcp_stdio_cwd: str
    app_host: str
    app_port: int
    app_api_keys: tuple[str, ...]
    session_ttl_sec: int
    session_max_messages: int
    session_max_threads: int
    session_db_path: str
    rate_limit_max: int
    rate_limit_window_ms: int


def load_config(env: Mapping[str, str] | None = None) -> HostConfig:
    src = env if env is not None else os.environ

    api_key = (src.get("GEMINI_API_KEY") or src.get("GOOGLE_API_KEY") or "").strip()
    model = (src.get("GEMINI_MODEL") or "gemini-3.5-flash-lite").strip() or "gemini-3.5-flash-lite"

    transport_raw = (src.get("MCP_TRANSPORT") or "stdio").strip().lower()
    if transport_raw == "streamable-http":
        transport_raw = "http"
    if transport_raw not in {"stdio", "http"}:
        raise ValueError(f"Unsupported MCP_TRANSPORT: {transport_raw!r}; expected 'stdio' or 'http'")

    allow_insecure = _parse_bool(src.get("MCP_ALLOW_INSECURE_HTTP"), False)
    http_url = _validate_mcp_http_url(
        (src.get("MCP_HTTP_URL") or "http://127.0.0.1:3001/mcp"),
        allow_insecure_remote=allow_insecure,
    )

    default_cmd, default_cwd = _default_mcp_paths()
    stdio_cmd = (src.get("MCP_STDIO_COMMAND") or "").strip() or default_cmd
    stdio_cwd = (src.get("MCP_STDIO_CWD") or "").strip() or default_cwd
    raw_args = (src.get("MCP_STDIO_ARGS") or "-m app.main").strip()
    stdio_args = tuple(shlex.split(raw_args, posix=(os.name != "nt")))

    return HostConfig(
        gemini_api_key=api_key,
        gemini_model=model,
        gemini_temperature=_parse_float(src.get("GEMINI_TEMPERATURE"), 0.0, 0.0, 2.0, "GEMINI_TEMPERATURE"),
        gemini_max_tokens=_parse_int(src.get("GEMINI_MAX_TOKENS"), 1800, 128, 8192, "GEMINI_MAX_TOKENS"),
        gemini_timeout_sec=_parse_float(src.get("GEMINI_TIMEOUT_SEC"), 30.0, 2.0, 300.0, "GEMINI_TIMEOUT_SEC"),
        max_tool_rounds=_parse_int(src.get("MAX_TOOL_ROUNDS"), 8, 1, 20, "MAX_TOOL_ROUNDS"),
        max_tool_output_chars=_parse_int(src.get("MAX_TOOL_OUTPUT_CHARS"), 28000, 2000, 200000, "MAX_TOOL_OUTPUT_CHARS"),
        mcp_transport=transport_raw,  # type: ignore[arg-type]
        mcp_http_url=http_url,
        mcp_http_auth_token=(src.get("MCP_HTTP_AUTH_TOKEN") or "").strip(),
        mcp_http_jwt_secret=(src.get("MCP_HTTP_JWT_SECRET") or "").strip(),
        mcp_http_jwt_issuer=(src.get("MCP_HTTP_JWT_ISSUER") or "pharma-ai-host").strip(),
        mcp_http_jwt_audience=(src.get("MCP_HTTP_JWT_AUDIENCE") or "pharma-mcp-server").strip(),
        mcp_http_ca_cert_path=(src.get("MCP_HTTP_CA_CERT_PATH") or "").strip(),
        mcp_http_timeout_sec=_parse_float(src.get("MCP_HTTP_TIMEOUT_SEC"), 30.0, 2.0, 300.0, "MCP_HTTP_TIMEOUT_SEC"),
        mcp_allow_insecure_http=allow_insecure,
        mcp_stdio_command=stdio_cmd,
        mcp_stdio_args=stdio_args,
        mcp_stdio_cwd=stdio_cwd,
        app_host=(src.get("APP_HOST") or "127.0.0.1").strip() or "127.0.0.1",
        app_port=_parse_int(src.get("APP_PORT"), 8081, 1, 65535, "APP_PORT"),
        app_api_keys=_parse_keys(src.get("APP_API_KEYS")),
        session_ttl_sec=_parse_int(src.get("SESSION_TTL_SEC"), 604800, 60, 2592000, "SESSION_TTL_SEC"),
        session_max_messages=_parse_int(src.get("SESSION_MAX_MESSAGES"), 30, 4, 200, "SESSION_MAX_MESSAGES"),
        session_max_threads=_parse_int(src.get("SESSION_MAX_THREADS"), 15, 1, 100, "SESSION_MAX_THREADS"),
        session_db_path=(
            (src.get("SESSION_DB_PATH") or "").strip()
            or str(Path(__file__).resolve().parents[1] / "data" / "host_sessions.sqlite3")
        ),
        rate_limit_max=_parse_int(src.get("RATE_LIMIT_MAX"), 60, 0, 10000, "RATE_LIMIT_MAX"),
        rate_limit_window_ms=_parse_int(src.get("RATE_LIMIT_WINDOW_MS"), 60000, 1000, 3600000, "RATE_LIMIT_WINDOW_MS"),
    )
