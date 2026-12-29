"""HTTP adapter configuration extending pharma_core.CoreConfig."""

from __future__ import annotations

from dataclasses import dataclass, fields
import os
from pathlib import Path
from typing import Mapping

import app  # noqa: F401 - ensures pharma_core bridge is registered
from pharma_core.context import (
    ApiKeyEntry,
    CoreConfig,
    Role,
    assert_safe_identifier,
    create_pg_pool,
    create_redis_client,
    load_core_config,
    load_local_env,
    parse_api_keys,
    parse_int,
)

load_local_env(Path(__file__).resolve().parents[1])


@dataclass(frozen=True)
class AppConfig(CoreConfig):
    api_host: str = "0.0.0.0"
    api_port: int = 8000
    service_name: str = "pharma-rest-api-py"
    service_version: str = "2.1.0"
    request_timeout_ms: int = 15000


def load_config(env: Mapping[str, str] | None = None) -> AppConfig:
    src = env if env is not None else os.environ
    base = load_core_config(src)
    base_kwargs = {f.name: getattr(base, f.name) for f in fields(CoreConfig)}
    return AppConfig(
        **base_kwargs,
        api_host=(src.get("API_HOST") or "0.0.0.0").strip() or "0.0.0.0",
        api_port=parse_int(src.get("API_PORT"), 8000, 0, 65535, "API_PORT"),
        service_name=(src.get("SERVICE_NAME") or "pharma-rest-api-py").strip(),
        service_version=(src.get("SERVICE_VERSION") or "2.1.0").strip(),
        request_timeout_ms=parse_int(src.get("REQUEST_TIMEOUT_MS"), 15000, 0, 300000, "REQUEST_TIMEOUT_MS"),
    )


__all__ = [
    "ApiKeyEntry",
    "AppConfig",
    "Role",
    "assert_safe_identifier",
    "create_pg_pool",
    "create_redis_client",
    "load_config",
    "parse_api_keys",
]
