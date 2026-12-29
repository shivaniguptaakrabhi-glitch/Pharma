"""CLI entrypoint supporting stdio (default) and fail-closed Streamable HTTP for Pharma MCP v2."""

from __future__ import annotations

import argparse
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import json
import sys

import uvicorn

from app.config import McpV2Config, load_config
from app.mcp_server import create_http_app, create_mcp_server
from app.rest_client import PharmaRestApiClient


def _stderr_log(level: str, event: str, **fields: object) -> None:
    payload = {
        "ts": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "level": level,
        "event": event,
        **fields,
    }
    print(json.dumps(payload), file=sys.stderr, flush=True)


def _check_startup_security(config: McpV2Config, transport: str) -> None:
    if config.api_auth_mode == "jwt" and not (config.api_jwt_secret and config.api_tenant_id):
        _stderr_log(
            "warn",
            "upstream_jwt_incomplete",
            message="PHARMA_API_JWT_SECRET and PHARMA_API_TENANT_ID are needed to mint upstream M2M JWTs.",
        )
    elif config.api_auth_mode == "api_key" and not config.api_key:
        _stderr_log(
            "warn",
            "upstream_api_key_unset",
            message="PHARMA_API_KEY is unset; authenticated calls to pharma-rest-api-py will fail.",
        )

    if transport == "streamable-http" and config.http_require_auth and not (config.http_auth_token or config.http_jwt_secret):
        raise SystemExit(
            "Security error: Streamable HTTP requires MCP_HTTP_AUTH_TOKEN or MCP_HTTP_JWT_SECRET."
        )


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Pharma Gold v2 Hardened MCP Server")
    parser.add_argument("--http", action="store_true", help="Run via hardened Streamable HTTP instead of stdio")
    args = parser.parse_args(argv)

    config = load_config()
    transport = "streamable-http" if args.http else config.transport
    _check_startup_security(config, transport)

    client = PharmaRestApiClient(config)
    mcp = create_mcp_server(config, client)

    if transport == "streamable-http":
        app = create_http_app(config, client, mcp)
        orig_lifespan = app.router.lifespan_context

        @asynccontextmanager
        async def _managed_lifespan(starlette_app):
            try:
                async with orig_lifespan(starlette_app) as state:
                    yield state
            finally:
                await client.aclose()

        app.router.lifespan_context = _managed_lifespan
        _stderr_log(
            "info",
            "mcp_v2_http_started",
            server=config.server_name,
            version=config.server_version,
            url=f"http://{config.http_host}:{config.http_port}{config.http_path}",
            auth_mode=config.api_auth_mode,
            inbound_auth_required=config.http_require_auth,
        )
        uvicorn.run(
            app,
            host=config.http_host,
            port=config.http_port,
            log_level="warning",
            timeout_graceful_shutdown=10,
        )
    else:
        _stderr_log(
            "info",
            "mcp_v2_stdio_started",
            server=config.server_name,
            version=config.server_version,
            auth_mode=config.api_auth_mode,
        )
        try:
            mcp.run(transport="stdio")
        finally:
            import asyncio
            try:
                asyncio.run(client.aclose())
            except RuntimeError:
                pass


if __name__ == "__main__":
    main()
