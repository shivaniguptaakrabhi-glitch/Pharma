"""Hardened async HTTP client calling pharma-rest-api-py (/v1/...) with zero secret/error leakage."""

from __future__ import annotations

import asyncio
import ssl
from typing import Any, Mapping
import uuid

import httpx

from app.config import McpV2Config
from app.security import ShortLivedJwtProvider


class UpstreamApiError(RuntimeError):
    """Sanitized upstream REST API failure safe to surface cleanly via MCP ToolError."""

    def __init__(self, status_code: int, error_code: str, message: str) -> None:
        super().__init__(f"[{error_code}] {message}")
        self.status_code = status_code
        self.error_code = error_code
        self.message = message


def _build_ssl_context(config: McpV2Config) -> ssl.SSLContext | bool:
    if not config.api_ca_cert_path and not config.api_client_cert_path:
        return True
    ctx = ssl.create_default_context(cafile=config.api_ca_cert_path or None)
    if config.api_client_cert_path and config.api_client_key_path:
        ctx.load_cert_chain(certfile=config.api_client_cert_path, keyfile=config.api_client_key_path)
    return ctx


class PharmaRestApiClient:
    """Zero-leak async REST client for pharma-rest-api-py supporting short-lived JWTs, mTLS, and proxy isolation."""

    def __init__(
        self,
        config: McpV2Config,
        *,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._cfg = config
        self._jwt_provider = ShortLivedJwtProvider(config) if config.api_auth_mode == "jwt" else None
        self._owns_client = http_client is None
        if http_client is not None:
            self._client = http_client
        else:
            timeout_sec = max(1.0, config.api_timeout_ms / 1000.0)
            self._client = httpx.AsyncClient(
                base_url=f"{config.api_base_url.rstrip('/')}/",
                timeout=httpx.Timeout(timeout_sec, connect=min(5.0, timeout_sec)),
                verify=_build_ssl_context(config),
                trust_env=config.api_enable_proxy,
                follow_redirects=False,
            )

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    def _auth_headers(self) -> dict[str, str]:
        headers: dict[str, str] = {
            "Accept": "application/json",
            "X-Request-ID": str(uuid.uuid4()),
        }
        if self._cfg.api_auth_mode == "jwt" and self._jwt_provider is not None:
            headers["Authorization"] = f"Bearer {self._jwt_provider.get_token()}"
            return headers

        if self._cfg.api_auth_mode == "bearer_token":
            if not self._cfg.api_bearer_token:
                raise UpstreamApiError(401, "unauthenticated", "PHARMA_API_BEARER_TOKEN is not configured.")
            headers["Authorization"] = f"Bearer {self._cfg.api_bearer_token}"
        else:
            if not self._cfg.api_key:
                raise UpstreamApiError(401, "unauthenticated", "PHARMA_API_KEY is not configured.")
            headers["X-API-Key"] = self._cfg.api_key

        if self._cfg.api_user_subject:
            headers["X-User-Subject"] = self._cfg.api_user_subject
        if self._cfg.api_tenant_id:
            headers["X-Tenant-ID"] = self._cfg.api_tenant_id
        return headers

    def _clean_params(self, params: Mapping[str, Any] | None) -> list[tuple[str, str]]:
        out: list[tuple[str, str]] = []
        if not params:
            return out
        for k, v in params.items():
            if v is None:
                continue
            if isinstance(v, (list, tuple)):
                for item in v:
                    if item is not None and str(item).strip() != "":
                        out.append((k, str(item)))
            elif isinstance(v, bool):
                out.append((k, "true" if v else "false"))
            elif str(v).strip() != "":
                out.append((k, str(v)))
        return out

    def _resolve_path(self, path: str) -> str:
        rel = path if path.startswith("/") else f"/{path}"
        if self._owns_client:
            return rel.lstrip("/")
        base = self._cfg.api_base_url.rstrip("/")
        return f"{base}{rel}"

    async def request_json(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        json_body: Mapping[str, Any] | None = None,
        authenticated: bool = True,
    ) -> dict[str, Any]:
        """Execute upstream REST request with bounded retries (GET only) and sanitized error mapping."""
        upper_m = method.upper()
        url_target = self._resolve_path(path)
        query_items = self._clean_params(params)
        attempts = (1 + self._cfg.api_retry_attempts) if upper_m == "GET" else 1

        last_exc: Exception | None = None
        for idx in range(attempts):
            headers = self._auth_headers() if authenticated else {"Accept": "application/json", "X-Request-ID": str(uuid.uuid4())}
            try:
                resp = await self._client.request(
                    upper_m,
                    url_target,
                    params=query_items or None,
                    json=dict(json_body) if json_body is not None else None,
                    headers=headers,
                )
            except (httpx.ReadTimeout, httpx.WriteTimeout) as exc:
                raise UpstreamApiError(504, "gateway_timeout", "Upstream pharma API request timed out.") from exc
            except httpx.PoolTimeout as exc:
                raise UpstreamApiError(503, "upstream_pool_exhausted", "Upstream HTTP client connection pool exhausted.") from exc
            except (httpx.ConnectTimeout, httpx.ConnectError) as exc:
                last_exc = exc
                if idx + 1 < attempts:
                    await asyncio.sleep(0.1)
                    continue
                if isinstance(exc, httpx.ConnectTimeout):
                    raise UpstreamApiError(504, "gateway_timeout", "Upstream pharma API connection timed out.") from exc
                raise UpstreamApiError(503, "upstream_unavailable", "Unable to reach upstream pharma REST API.") from exc
            except httpx.TimeoutException as exc:
                raise UpstreamApiError(504, "gateway_timeout", "Upstream pharma API request timed out.") from exc
            except httpx.RequestError as exc:
                raise UpstreamApiError(503, "upstream_unavailable", "Upstream pharma API transport error.") from exc

            if resp.status_code >= 500 and resp.status_code != 504 and idx + 1 < attempts:
                await asyncio.sleep(0.1)
                continue

            if len(resp.content) > self._cfg.max_response_bytes:
                raise UpstreamApiError(502, "payload_too_large", "Upstream response exceeded configured size limit.")

            if resp.status_code >= 400:
                err_code = f"http_{resp.status_code}"
                msg = "Upstream request rejected."
                try:
                    body = resp.json()
                    if isinstance(body, dict) and isinstance(body.get("error"), dict):
                        err_code = str(body["error"].get("code") or err_code)
                        msg = str(body["error"].get("message") or msg)
                except ValueError:
                    pass
                raise UpstreamApiError(resp.status_code, err_code, msg[:300])

            try:
                data = resp.json()
            except ValueError as exc:
                raise UpstreamApiError(502, "invalid_json", "Upstream returned non-JSON payload.") from exc

            return data if isinstance(data, dict) else {"items": data}

        raise UpstreamApiError(503, "upstream_unavailable", f"Upstream failed after retries: {last_exc}")
