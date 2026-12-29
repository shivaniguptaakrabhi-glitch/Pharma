"""Validated security-first configuration for pharma-mcp-server-v2-py."""

from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
from typing import Literal, Mapping
from urllib.parse import urlparse

from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[1] / ".env", override=False)

TransportMode = Literal["stdio", "streamable-http"]
UpstreamAuthMode = Literal["jwt", "api_key", "bearer_token"]

_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


def _parse_bool(raw: str | None, default: bool) -> bool:
    if raw is None or raw.strip() == "":
        return default
    val = raw.strip().lower()
    if val in {"1", "true", "yes", "on"}:
        return True
    if val in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"Invalid boolean value: {raw!r}")


def _parse_int(raw: str | None, default: int, min_val: int, max_val: int, name: str) -> int:
    if raw is None or raw.strip() == "":
        return default
    val = int(raw.strip())
    if val < min_val or val > max_val:
        raise ValueError(f"{name} must be between {min_val} and {max_val}, got {val}")
    return val


def _parse_csv(raw: str | None, default: tuple[str, ...]) -> tuple[str, ...]:
    if raw is None or not raw.strip():
        return default
    items = tuple(p.strip() for p in raw.split(",") if p.strip())
    return items or default


def _validate_upstream_url(raw_url: str, *, allow_insecure_remote: bool) -> str:
    url = raw_url.strip().rstrip("/")
    parsed = urlparse(url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"PHARMA_API_BASE_URL must be a valid http/https URL, got {raw_url!r}")
    host = (parsed.hostname or "").lower()
    if parsed.scheme == "http" and host not in _LOOPBACK_HOSTS and not allow_insecure_remote:
        raise ValueError(
            f"Refusing insecure plain HTTP upstream '{host}' without PHARMA_API_ALLOW_INSECURE_HTTP=true. Use HTTPS."
        )
    return url


@dataclass(frozen=True)
class McpV2Config:
    # Upstream pharma-rest-api-py connection & M2M identity
    api_base_url: str
    api_auth_mode: UpstreamAuthMode
    api_key: str
    api_bearer_token: str
    api_jwt_secret: str
    api_jwt_issuer: str
    api_jwt_audience: str
    api_jwt_ttl_sec: int
    api_tenant_id: str
    api_user_subject: str
    api_role: str
    api_scopes: tuple[str, ...]
    api_timeout_ms: int
    api_retry_attempts: int
    api_ca_cert_path: str
    api_client_cert_path: str
    api_client_key_path: str
    api_enable_proxy: bool
    api_allow_insecure_http: bool
    max_response_bytes: int

    # MCP server transport & inbound security
    transport: TransportMode
    http_host: str
    http_port: int
    http_path: str
    stateless_http: bool
    http_allowed_hosts: tuple[str, ...]
    http_allowed_origins: tuple[str, ...]
    http_auth_token: str
    http_jwt_secret: str
    http_jwt_issuer: str
    http_jwt_audience: str
    http_require_auth: bool
    http_max_body_bytes: int

    # Observability & safety limits
    server_name: str
    server_version: str
    enable_crosswalk_and_audit_tools: bool
    default_sources: tuple[str, ...]


def load_config(env: Mapping[str, str] | None = None) -> McpV2Config:
    src = env if env is not None else os.environ

    allow_insecure = _parse_bool(src.get("PHARMA_API_ALLOW_INSECURE_HTTP"), False)
    raw_base = (src.get("PHARMA_API_BASE_URL") or "http://127.0.0.1:8000/v1").strip()
    api_base_url = _validate_upstream_url(raw_base, allow_insecure_remote=allow_insecure)

    auth_mode_raw = (src.get("PHARMA_API_AUTH_MODE") or "").strip().lower()
    jwt_secret = (src.get("PHARMA_API_JWT_SECRET") or "").strip()
    bearer_tok = (src.get("PHARMA_API_BEARER_TOKEN") or "").strip()
    api_key = (src.get("PHARMA_API_KEY") or "").strip()

    if not auth_mode_raw:
        if jwt_secret:
            auth_mode_raw = "jwt"
        elif bearer_tok:
            auth_mode_raw = "bearer_token"
        else:
            auth_mode_raw = "api_key"

    if auth_mode_raw not in {"jwt", "api_key", "bearer_token"}:
        raise ValueError(f"Unsupported PHARMA_API_AUTH_MODE: {auth_mode_raw!r}")

    transport_raw = (src.get("MCP_TRANSPORT") or "stdio").strip().lower()
    if transport_raw == "http":
        transport_raw = "streamable-http"
    if transport_raw not in {"stdio", "streamable-http"}:
        raise ValueError(f"Unsupported MCP_TRANSPORT: {transport_raw!r}; expected 'stdio' or 'streamable-http'")

    http_host = (src.get("MCP_HTTP_HOST") or "127.0.0.1").strip() or "127.0.0.1"
    http_path = (src.get("MCP_HTTP_PATH") or "/mcp").strip() or "/mcp"
    if not http_path.startswith("/"):
        http_path = "/" + http_path

    http_auth_token = (src.get("MCP_HTTP_AUTH_TOKEN") or "").strip()
    http_jwt_secret = (src.get("MCP_HTTP_JWT_SECRET") or "").strip()
    http_require_auth = _parse_bool(src.get("MCP_HTTP_REQUIRE_AUTH"), True)

    if transport_raw == "streamable-http":
        if http_host not in _LOOPBACK_HOSTS and not http_require_auth:
            raise ValueError(
                f"Refusing unauthenticated Streamable HTTP on non-loopback host {http_host!r}."
            )
        if http_require_auth and not (http_auth_token or http_jwt_secret):
            raise ValueError(
                "Streamable HTTP requires MCP_HTTP_AUTH_TOKEN or MCP_HTTP_JWT_SECRET when MCP_HTTP_REQUIRE_AUTH is enabled."
            )

    cert_path = (src.get("PHARMA_API_CLIENT_CERT_PATH") or "").strip()
    key_path = (src.get("PHARMA_API_CLIENT_KEY_PATH") or "").strip()
    if bool(cert_path) ^ bool(key_path):
        raise ValueError("PHARMA_API_CLIENT_CERT_PATH and PHARMA_API_CLIENT_KEY_PATH must both be set for mTLS.")

    role = (src.get("PHARMA_API_ROLE") or "reader").strip().lower()
    if role not in {"reader", "analyst", "admin"}:
        raise ValueError(f"Invalid PHARMA_API_ROLE: {role!r}")

    return McpV2Config(
        api_base_url=api_base_url,
        api_auth_mode=auth_mode_raw,  # type: ignore[arg-type]
        api_key=api_key,
        api_bearer_token=bearer_tok,
        api_jwt_secret=jwt_secret,
        api_jwt_issuer=(src.get("PHARMA_API_JWT_ISSUER") or "pharma-mcp-server-v2").strip(),
        api_jwt_audience=(src.get("PHARMA_API_JWT_AUDIENCE") or "pharma-rest-api").strip(),
        api_jwt_ttl_sec=_parse_int(src.get("PHARMA_API_JWT_TTL_SEC"), 60, 15, 900, "PHARMA_API_JWT_TTL_SEC"),
        api_tenant_id=(src.get("PHARMA_API_TENANT_ID") or "").strip(),
        api_user_subject=(src.get("PHARMA_API_USER_SUBJECT") or "mcp-service@hospital.local").strip(),
        api_role=role,
        api_scopes=_parse_csv(src.get("PHARMA_API_SCOPES"), ("pharma:read",)),
        api_timeout_ms=_parse_int(src.get("PHARMA_API_TIMEOUT_MS"), 15000, 1000, 120000, "PHARMA_API_TIMEOUT_MS"),
        api_retry_attempts=_parse_int(src.get("PHARMA_API_RETRY_ATTEMPTS"), 1, 0, 3, "PHARMA_API_RETRY_ATTEMPTS"),
        api_ca_cert_path=(src.get("PHARMA_API_CA_CERT_PATH") or "").strip(),
        api_client_cert_path=cert_path,
        api_client_key_path=key_path,
        api_enable_proxy=_parse_bool(src.get("PHARMA_API_ENABLE_PROXY"), False),
        api_allow_insecure_http=allow_insecure,
        max_response_bytes=_parse_int(src.get("MCP_MAX_RESPONSE_BYTES"), 262144, 16384, 4194304, "MCP_MAX_RESPONSE_BYTES"),
        transport=transport_raw,  # type: ignore[arg-type]
        http_host=http_host,
        http_port=_parse_int(src.get("MCP_HTTP_PORT"), 3001, 1, 65535, "MCP_HTTP_PORT"),
        http_path=http_path,
        stateless_http=_parse_bool(src.get("MCP_STATELESS_HTTP"), True),
        http_allowed_hosts=_parse_csv(
            src.get("MCP_ALLOWED_HOSTS"),
            ("127.0.0.1", "localhost", "[::1]", "127.0.0.1:*", "localhost:*", "[::1]:*"),
        ),
        http_allowed_origins=_parse_csv(
            src.get("MCP_ALLOWED_ORIGINS"),
            ("http://127.0.0.1:*", "http://localhost:*", "http://[::1]:*"),
        ),
        http_auth_token=http_auth_token,
        http_jwt_secret=http_jwt_secret,
        http_jwt_issuer=(src.get("MCP_HTTP_JWT_ISSUER") or "pharma-ai-host").strip(),
        http_jwt_audience=(src.get("MCP_HTTP_JWT_AUDIENCE") or "pharma-mcp-server").strip(),
        http_require_auth=http_require_auth,
        http_max_body_bytes=_parse_int(src.get("MCP_HTTP_MAX_BODY_BYTES"), 1048576, 4096, 4194304, "MCP_HTTP_MAX_BODY_BYTES"),
        server_name=(src.get("MCP_SERVER_NAME") or "pharma-gold-v2-mcp").strip(),
        server_version=(src.get("MCP_SERVER_VERSION") or "2.1.0").strip(),
        enable_crosswalk_and_audit_tools=_parse_bool(src.get("MCP_ENABLE_GOVERNANCE_TOOLS"), False),
        default_sources=_parse_csv(src.get("MCP_DEFAULT_SOURCES"), ()),
    )
