"""Core configuration, RequestContext, PostgreSQL read-only pool, and Redis client builders."""

from __future__ import annotations

from dataclasses import dataclass, field
import os
from pathlib import Path
import re
from typing import Literal, Mapping
from uuid import UUID

from dotenv import load_dotenv
from psycopg_pool import ConnectionPool
import redis

Role = Literal["reader", "analyst", "admin"]
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def load_local_env(project_root: Path | None = None) -> None:
    """Load .env from explicit project root if present (never walking above workspace root)."""
    if project_root is not None:
        env_file = project_root / ".env"
        if env_file.is_file():
            load_dotenv(dotenv_path=env_file, override=False)


def assert_safe_identifier(identifier: str) -> str:
    """Validate SQL schema/table identifiers strictly before formatting SQL strings."""
    if not _IDENTIFIER_RE.fullmatch(identifier):
        raise ValueError(f"Unsafe SQL identifier: {identifier!r}")
    return identifier


def parse_bool(raw: str | None, default: bool) -> bool:
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() not in {"false", "0", "no", "off"}


def parse_int(raw: str | None, default: int, min_val: int, max_val: int, name: str) -> int:
    if raw is None or raw.strip() == "":
        return default
    val = int(raw.strip())
    if val < min_val or val > max_val:
        raise ValueError(f"{name} must be between {min_val} and {max_val}, got {val}")
    return val


def parse_float(raw: str | None, default: float, min_val: float, max_val: float, name: str) -> float:
    if raw is None or raw.strip() == "":
        return default
    val = float(raw.strip())
    if val < min_val or val > max_val:
        raise ValueError(f"{name} must be between {min_val} and {max_val}, got {val}")
    return val


@dataclass(frozen=True)
class ApiKeyEntry:
    role: Role
    pinned_tenant_id: str | None = None
    allow_subject_delegation: bool = False


def parse_api_keys(raw: str) -> dict[str, ApiKeyEntry]:
    """Parse 'key1:reader,key2:analyst:tenant_uuid[:delegate],key3:admin' into ApiKeyEntry mappings."""
    mapping: dict[str, ApiKeyEntry] = {}
    for entry in raw.split(","):
        trimmed = entry.strip()
        if not trimmed:
            continue
        parts = [p.strip() for p in trimmed.split(":")]
        if len(parts) == 1:
            mapping[parts[0]] = ApiKeyEntry(role="reader")
            continue
        key = parts[0]
        role = parts[1].lower()
        if role not in ("reader", "analyst", "admin"):
            raise ValueError(f"Invalid role '{role}' in API keys configuration")
        pinned_tenant: str | None = None
        if len(parts) >= 3 and parts[2]:
            pinned_tenant = str(UUID(parts[2]))
        allow_delegation = len(parts) >= 4 and parts[3].lower() in ("delegate", "true", "1", "yes")
        if key:
            mapping[key] = ApiKeyEntry(
                role=role,  # type: ignore[arg-type]
                pinned_tenant_id=pinned_tenant,
                allow_subject_delegation=allow_delegation,
            )
    return mapping


@dataclass(frozen=True)
class RequestContext:
    """Verified multi-tenant identity context propagated into all Intelligence Core operations."""

    tenant_id: str
    user_subject: str
    role: Role = "reader"
    scopes: tuple[str, ...] = field(default_factory=tuple)
    auth_method: str = "none"
    request_id: str | None = None


@dataclass(frozen=True)
class CoreConfig:
    gold_schema: str
    database_url: str | None
    pg_pool_min: int
    pg_pool_max: int
    pg_idle_timeout_ms: int
    pg_connection_timeout_sec: float
    pg_statement_timeout_ms: int
    pg_ssl: bool
    redis_url: str | None
    redis_enabled: bool
    redis_key_prefix: str
    redis_socket_timeout_sec: float
    redis_connect_timeout_sec: float
    redis_default_ttl_sec: int
    redis_auth_snapshot_ttl_sec: int
    redis_negative_ttl_sec: int
    rate_limit_max: int
    rate_limit_window_ms: int
    auth_required: bool
    api_keys: dict[str, ApiKeyEntry]
    jwt_secret: str
    jwt_issuer: str
    jwt_audience: str
    jwt_leeway_sec: int
    abdm_enabled: bool
    abdm_auth_url: str | None
    abdm_drug_search_url: str | None
    abdm_client_id: str | None
    abdm_client_secret: str | None
    abdm_api_key: str | None
    abdm_cm_id: str | None
    abdm_timeout_sec: float
    abdm_live_cache_ttl_sec: int
    fuzzy_similarity_threshold: float
    abdm_writeback_database_url: str | None = None
    abdm_writeback_enabled: bool = False
    abdm_live_auto_approve: bool = False
    snowstorm_enabled: bool = False
    snowstorm_base_url: str | None = None
    snowstorm_branch: str = "MAIN"
    snowstorm_api_key: str | None = None
    snowstorm_bearer_token: str | None = None
    snowstorm_timeout_sec: float = 4.0
    snowstorm_cache_ttl_sec: int = 3600
    snowstorm_allow_insecure_http: bool = False
    redis_circuit_breaker_sec: float = 15.0


def load_core_config(env: Mapping[str, str] | None = None) -> CoreConfig:
    src = env if env is not None else os.environ
    gold_schema = assert_safe_identifier((src.get("GOLD_SCHEMA") or "gold").strip() or "gold")
    dsn = (src.get("API_DATABASE_URL") or src.get("DATABASE_URL") or "").strip() or None
    redis_url = (src.get("REDIS_URL") or "").strip() or None
    redis_enabled = parse_bool(src.get("REDIS_ENABLED"), True) and bool(redis_url)

    abdm_search_url = (src.get("ABDM_DRUG_SEARCH_URL") or "").strip() or None
    abdm_auth_url = (src.get("ABDM_AUTH_URL") or "").strip() or None
    abdm_client_id = (src.get("ABDM_CLIENT_ID") or "").strip() or None
    abdm_client_secret = (src.get("ABDM_CLIENT_SECRET") or "").strip() or None
    abdm_api_key = (src.get("ABDM_API_KEY") or "").strip() or None
    abdm_has_creds = bool(abdm_api_key or (abdm_auth_url and abdm_client_id and abdm_client_secret))
    abdm_enabled = parse_bool(src.get("ABDM_API_ENABLED"), True) and bool(abdm_search_url) and abdm_has_creds
    abdm_writeback_dsn = (
        src.get("ABDM_WRITEBACK_DATABASE_URL") or src.get("GOLD_WRITER_DATABASE_URL") or ""
    ).strip() or None
    abdm_writeback_enabled = parse_bool(src.get("ABDM_WRITEBACK_ENABLED"), True) and bool(abdm_writeback_dsn)
    abdm_live_auto_approve = parse_bool(src.get("ABDM_LIVE_AUTO_APPROVE"), False)

    snowstorm_base_url = (src.get("SNOWSTORM_BASE_URL") or "").strip().rstrip("/") or None
    snowstorm_allow_insecure = parse_bool(src.get("SNOWSTORM_ALLOW_INSECURE_HTTP"), False)
    snowstorm_enabled = parse_bool(src.get("SNOWSTORM_ENABLED"), False) and bool(snowstorm_base_url)
    if snowstorm_base_url:
        from urllib.parse import urlparse
        parsed_sn = urlparse(snowstorm_base_url)
        sn_host = (parsed_sn.hostname or "").lower()
        if parsed_sn.scheme not in {"http", "https"} or not parsed_sn.netloc:
            raise ValueError(f"SNOWSTORM_BASE_URL must be a valid http/https URL, got {snowstorm_base_url!r}")
        if parsed_sn.scheme == "http" and sn_host not in {"127.0.0.1", "localhost", "::1"} and not snowstorm_allow_insecure:
            raise ValueError(
                f"Refusing plain HTTP SNOWSTORM_BASE_URL '{sn_host}' without SNOWSTORM_ALLOW_INSECURE_HTTP=true."
            )

    return CoreConfig(
        gold_schema=gold_schema,
        database_url=dsn,
        pg_pool_min=parse_int(src.get("PG_POOL_MIN"), 2, 1, 50, "PG_POOL_MIN"),
        pg_pool_max=parse_int(src.get("PG_POOL_MAX"), 20, 1, 100, "PG_POOL_MAX"),
        pg_idle_timeout_ms=parse_int(src.get("PG_IDLE_TIMEOUT_MS"), 30000, 1000, 300000, "PG_IDLE_TIMEOUT_MS"),
        pg_connection_timeout_sec=parse_float(
            src.get("PG_CONNECTION_TIMEOUT_SEC"), 5.0, 0.5, 60.0, "PG_CONNECTION_TIMEOUT_SEC"
        ),
        pg_statement_timeout_ms=parse_int(
            src.get("PG_STATEMENT_TIMEOUT_MS"), 15000, 500, 300000, "PG_STATEMENT_TIMEOUT_MS"
        ),
        pg_ssl=parse_bool(src.get("PG_SSL"), False),
        redis_url=redis_url,
        redis_enabled=redis_enabled,
        redis_key_prefix=(src.get("REDIS_KEY_PREFIX") or "pharma:v2").strip().rstrip(":"),
        redis_socket_timeout_sec=parse_float(
            src.get("REDIS_SOCKET_TIMEOUT_SEC"), 1.5, 0.1, 30.0, "REDIS_SOCKET_TIMEOUT_SEC"
        ),
        redis_connect_timeout_sec=parse_float(
            src.get("REDIS_CONNECT_TIMEOUT_SEC"), 1.5, 0.1, 30.0, "REDIS_CONNECT_TIMEOUT_SEC"
        ),
        redis_default_ttl_sec=parse_int(src.get("REDIS_DEFAULT_TTL_SEC"), 300, 1, 86400, "REDIS_DEFAULT_TTL_SEC"),
        redis_auth_snapshot_ttl_sec=parse_int(
            src.get("REDIS_AUTH_SNAPSHOT_TTL_SEC"), 30, 1, 600, "REDIS_AUTH_SNAPSHOT_TTL_SEC"
        ),
        redis_negative_ttl_sec=parse_int(src.get("REDIS_NEGATIVE_TTL_SEC"), 300, 1, 3600, "REDIS_NEGATIVE_TTL_SEC"),
        rate_limit_max=parse_int(src.get("RATE_LIMIT_MAX"), 120, 0, 100000, "RATE_LIMIT_MAX"),
        rate_limit_window_ms=parse_int(src.get("RATE_LIMIT_WINDOW_MS"), 60000, 1000, 3600000, "RATE_LIMIT_WINDOW_MS"),
        auth_required=parse_bool(src.get("AUTH_REQUIRED"), True),
        api_keys=parse_api_keys(src.get("REST_API_KEYS") or src.get("PHARMA_API_KEYS") or ""),
        jwt_secret=(src.get("JWT_SECRET") or "").strip(),
        jwt_issuer=(src.get("JWT_ISSUER") or "").strip(),
        jwt_audience=(src.get("JWT_AUDIENCE") or "").strip(),
        jwt_leeway_sec=parse_int(src.get("JWT_LEEWAY_SEC"), 10, 0, 300, "JWT_LEEWAY_SEC"),
        abdm_enabled=abdm_enabled,
        abdm_auth_url=abdm_auth_url,
        abdm_drug_search_url=abdm_search_url,
        abdm_client_id=abdm_client_id,
        abdm_client_secret=abdm_client_secret,
        abdm_api_key=abdm_api_key,
        abdm_cm_id=(src.get("ABDM_CM_ID") or "").strip() or None,
        abdm_timeout_sec=parse_float(src.get("ABDM_TIMEOUT_SEC"), 4.0, 0.5, 30.0, "ABDM_TIMEOUT_SEC"),
        abdm_live_cache_ttl_sec=parse_int(
            src.get("ABDM_LIVE_CACHE_TTL_SEC"), 600, 10, 86400, "ABDM_LIVE_CACHE_TTL_SEC"
        ),
        fuzzy_similarity_threshold=parse_float(
            src.get("FUZZY_SIMILARITY_THRESHOLD"), 0.22, 0.05, 0.95, "FUZZY_SIMILARITY_THRESHOLD"
        ),
        abdm_writeback_database_url=abdm_writeback_dsn,
        abdm_writeback_enabled=abdm_writeback_enabled,
        abdm_live_auto_approve=abdm_live_auto_approve,
        snowstorm_enabled=snowstorm_enabled,
        snowstorm_base_url=snowstorm_base_url,
        snowstorm_branch=(src.get("SNOWSTORM_BRANCH") or "MAIN").strip() or "MAIN",
        snowstorm_api_key=(src.get("SNOWSTORM_API_KEY") or "").strip() or None,
        snowstorm_bearer_token=(src.get("SNOWSTORM_BEARER_TOKEN") or "").strip() or None,
        snowstorm_timeout_sec=parse_float(src.get("SNOWSTORM_TIMEOUT_SEC"), 4.0, 0.5, 30.0, "SNOWSTORM_TIMEOUT_SEC"),
        snowstorm_cache_ttl_sec=parse_int(src.get("SNOWSTORM_CACHE_TTL_SEC"), 3600, 10, 86400, "SNOWSTORM_CACHE_TTL_SEC"),
        snowstorm_allow_insecure_http=snowstorm_allow_insecure,
        redis_circuit_breaker_sec=parse_float(
            src.get("REDIS_CIRCUIT_BREAKER_SEC"), 15.0, 0.0, 300.0, "REDIS_CIRCUIT_BREAKER_SEC"
        ),
    )


def create_pg_pool(config: CoreConfig) -> ConnectionPool:
    """Create a read-only psycopg3 connection pool with statement_timeout and optional SSL."""
    if not config.database_url:
        raise ValueError("DATABASE_URL (or API_DATABASE_URL) is required to initialize PostgreSQL pool.")
    conn_kwargs: dict[str, str] = {
        "options": (
            f"-c statement_timeout={config.pg_statement_timeout_ms} "
            "-c default_transaction_read_only=on"
        )
    }
    if config.pg_ssl:
        conn_kwargs["sslmode"] = "require"
    return ConnectionPool(
        conninfo=config.database_url,
        min_size=config.pg_pool_min,
        max_size=max(config.pg_pool_min, config.pg_pool_max),
        max_idle=config.pg_idle_timeout_ms / 1000.0,
        timeout=config.pg_connection_timeout_sec,
        kwargs=conn_kwargs,
        open=True,
    )


def create_writeback_pg_pool(config: CoreConfig) -> ConnectionPool | None:
    """Create a dedicated read-write pool for Gold v2 live ABDM write-back (never reuses app_reader)."""
    if not config.abdm_writeback_enabled or not config.abdm_writeback_database_url:
        return None
    conn_kwargs: dict[str, str] = {
        "options": f"-c statement_timeout={config.pg_statement_timeout_ms}"
    }
    if config.pg_ssl:
        conn_kwargs["sslmode"] = "require"
    return ConnectionPool(
        conninfo=config.abdm_writeback_database_url,
        min_size=1,
        max_size=max(2, min(5, config.pg_pool_max)),
        max_idle=config.pg_idle_timeout_ms / 1000.0,
        timeout=config.pg_connection_timeout_sec,
        kwargs=conn_kwargs,
        open=True,
    )


def create_redis_client(config: CoreConfig) -> redis.Redis | None:
    """Create a bounded-timeout Redis client, returning None if Redis is disabled."""
    if not config.redis_enabled or not config.redis_url:
        return None
    return redis.Redis.from_url(
        config.redis_url,
        decode_responses=True,
        socket_timeout=config.redis_socket_timeout_sec,
        socket_connect_timeout=config.redis_connect_timeout_sec,
        retry_on_timeout=False,
        health_check_interval=30,
    )
