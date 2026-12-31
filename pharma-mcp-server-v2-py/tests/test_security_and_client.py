"""Security tests: config fail-closed gates, secret scrubbing, short-lived JWTs, and HTTP Bearer/JWT middleware."""

from __future__ import annotations

from pathlib import Path
import importlib.util
import sys
import time

import httpx
import jwt
import pytest
from starlette.testclient import TestClient

from app.config import load_config
from app.mcp_server import create_http_app, create_mcp_server
from app.rest_client import PharmaRestApiClient, UpstreamApiError
from app.security import ShortLivedJwtProvider, scrub_sensitive

_REST_API_DIR = str(Path(__file__).resolve().parents[2] / "pharma-rest-api-py")
_CORE_DIR = str(Path(__file__).resolve().parents[2] / "pharma-intelligence-core")
for _p in (_REST_API_DIR, _CORE_DIR):
    if _p not in sys.path:
        sys.path.insert(0, _p)


def test_config_rejects_insecure_remote_http_and_unauthenticated_mcp_http() -> None:
    with pytest.raises(ValueError, match="Refusing insecure plain HTTP"):
        load_config({"PHARMA_API_BASE_URL": "http://api.hospital.org/v1"})

    with pytest.raises(ValueError, match="requires MCP_HTTP_AUTH_TOKEN or MCP_HTTP_JWT_SECRET"):
        load_config({"MCP_TRANSPORT": "streamable-http"})

    with pytest.raises(ValueError, match="mTLS"):
        load_config({"PHARMA_API_CLIENT_CERT_PATH": "/tmp/client.crt"})

    ok_cfg = load_config(
        {
            "MCP_TRANSPORT": "streamable-http",
            "MCP_HTTP_AUTH_TOKEN": "strong-token-value-12345",
            "PHARMA_API_JWT_SECRET": "a-very-strong-32-plus-character-jwt-secret",
            "PHARMA_API_TENANT_ID": "11111111-1111-1111-1111-111111111111",
        }
    )
    assert ok_cfg.http_require_auth is True
    assert ok_cfg.api_auth_mode == "jwt"


def test_secret_scrubbing_redacts_tokens_and_keys() -> None:
    raw = {
        "Authorization": "Bearer secret.jwt.token",
        "x-api-key": "super-secret-key",
        "nested": [{"token": "tok-123", "q": "Dolo 650"}],
    }
    cleaned = scrub_sensitive(raw)
    assert cleaned["Authorization"] == "[REDACTED]"
    assert cleaned["x-api-key"] == "[REDACTED]"
    assert cleaned["nested"][0]["token"] == "[REDACTED]"
    assert cleaned["nested"][0]["q"] == "Dolo 650"
    assert scrub_sensitive("Bearer abc.def") == "Bearer [REDACTED]"


def test_short_lived_jwt_provider_mints_scoped_reader_tokens() -> None:
    secret = "super-strong-m2m-secret-32-chars-minimum!!"
    cfg = load_config(
        {
            "PHARMA_API_AUTH_MODE": "jwt",
            "PHARMA_API_JWT_SECRET": secret,
            "PHARMA_API_TENANT_ID": "11111111-1111-1111-1111-111111111111",
            "PHARMA_API_JWT_TTL_SEC": "30",
        }
    )
    provider = ShortLivedJwtProvider(cfg)
    tok1 = provider.get_token()
    tok2 = provider.get_token()
    assert tok1 == tok2  # Reused inside short cache window

    decoded = jwt.decode(
        tok1,
        secret,
        algorithms=["HS256"],
        audience="pharma-rest-api",
        issuer="pharma-mcp-server-v2",
    )
    assert decoded["tenant_id"] == "11111111-1111-1111-1111-111111111111"
    assert decoded["role"] == "reader"
    assert decoded["scopes"] == ["pharma:read"]
    assert decoded["exp"] - decoded["iat"] == 30
    assert decoded["exp"] > int(time.time())


def _import_rest_api_symbols():
    saved_app = {k: v for k, v in list(sys.modules.items()) if k == "app" or k.startswith("app.")}
    saved_tests = {k: v for k, v in list(sys.modules.items()) if k == "tests" or k.startswith("tests.")}
    for k in list(saved_app) + list(saved_tests):
        sys.modules.pop(k, None)
    sys.path.insert(0, _CORE_DIR)
    sys.path.insert(0, _REST_API_DIR)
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


@pytest.mark.anyio
async def test_upstream_jwt_auth_and_least_privilege_rbac_against_rest_api() -> None:
    RedisCacheManager, RateLimiter, load_rest_cfg, create_rest_app, FakeGoldV2Repository, FakeRedis, TENANT_A = (
        _import_rest_api_symbols()
    )

    jwt_secret = "shared-m2m-secret-at-least-32-characters!!"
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
        rate_limiter=RateLimiter(100, 60000, redis_client=redis_double),
    )

    mcp_cfg = load_config(
        {
            "PHARMA_API_BASE_URL": "http://127.0.0.1:8000/v1",
            "PHARMA_API_AUTH_MODE": "jwt",
            "PHARMA_API_JWT_SECRET": jwt_secret,
            "PHARMA_API_TENANT_ID": TENANT_A,
            "PHARMA_API_USER_SUBJECT": "alice@hospital-a.org",
            "PHARMA_API_ROLE": "reader",
        }
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=rest_app), base_url="http://127.0.0.1:8000") as async_http:
        client = PharmaRestApiClient(mcp_cfg, http_client=async_http)
        res = await client.request_json("GET", "/medicines/search", params={"q": "Dolo", "sources": ["abdm"]})
        assert res["items"][0]["abdm_generic_sctid"] == "372665008123456789"

        # Least-privilege: default reader token cannot call analyst-only audit endpoints
        with pytest.raises(UpstreamApiError) as exc_info:
            await client.request_json("GET", "/audit/events")
        assert exc_info.value.status_code == 403


def test_streamable_http_enforces_bearer_jwt_and_security_headers() -> None:
    http_jwt_secret = "host-to-mcp-hs256-secret-32-chars-minimum!!"
    cfg = load_config(
        {
            "MCP_TRANSPORT": "streamable-http",
            "MCP_HTTP_AUTH_TOKEN": "static-bearer-token-999",
            "MCP_HTTP_JWT_SECRET": http_jwt_secret,
            "MCP_HTTP_JWT_ISSUER": "pharma-ai-host",
            "MCP_HTTP_JWT_AUDIENCE": "pharma-mcp-server",
            "PHARMA_API_JWT_SECRET": "upstream-secret-32-characters-minimum!!",
            "PHARMA_API_TENANT_ID": "11111111-1111-1111-1111-111111111111",
        }
    )
    client = PharmaRestApiClient(cfg)
    mcp = create_mcp_server(cfg, client)
    http_app = create_http_app(cfg, client, mcp)

    with TestClient(http_app, base_url="http://127.0.0.1:3001") as tc:
        # Unauthenticated /mcp rejected fail-closed with 401
        r_unauth = tc.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
        assert r_unauth.status_code == 401
        assert r_unauth.headers["WWW-Authenticate"] == "Bearer"

        # Invalid/forged JWT rejected
        bad_jwt = jwt.encode(
            {"iss": "evil", "aud": "pharma-mcp-server", "sub": "x", "iat": 1, "exp": 9999999999},
            http_jwt_secret,
            algorithm="HS256",
        )
        r_bad = tc.post(
            "/mcp",
            headers={"Authorization": f"Bearer {bad_jwt}"},
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
        )
        assert r_bad.status_code == 401

        # DNS rebinding check rejects foreign Host header
        r_rebind = tc.post(
            "/mcp",
            headers={"Authorization": "Bearer static-bearer-token-999", "Host": "evil.attacker.com"},
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
        )
        assert r_rebind.status_code in {400, 403, 421}

        # Valid JWT passes auth middleware and gets security headers
        now = int(time.time())
        good_jwt = jwt.encode(
            {
                "iss": "pharma-ai-host",
                "aud": "pharma-mcp-server",
                "sub": "pharma-ai-host",
                "iat": now,
                "exp": now + 60,
            },
            http_jwt_secret,
            algorithm="HS256",
        )
        r_ok = tc.post(
            "/mcp",
            headers={
                "Authorization": f"Bearer {good_jwt}",
                "Accept": "application/json, text/event-stream",
            },
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {},
                    "clientInfo": {"name": "test-client", "version": "1.0"},
                },
            },
        )
        assert r_ok.status_code == 200
        assert r_ok.headers["X-Content-Type-Options"] == "nosniff"
        assert r_ok.headers["X-Frame-Options"] == "DENY"
        assert r_ok.headers["Cache-Control"] == "no-store"


def test_rest_client_preserves_v1_path_prefix() -> None:
    mcp_cfg = load_config(
        {
            "PHARMA_API_BASE_URL": "https://api.example.com/proxy/v1",
            "PHARMA_API_AUTH_MODE": "jwt",
            "PHARMA_API_JWT_SECRET": "shared-m2m-secret-at-least-32-characters!!",
            "PHARMA_API_TENANT_ID": "11111111-1111-1111-1111-111111111111",
        }
    )
    client = PharmaRestApiClient(mcp_cfg)
    joined = client._client.base_url.join(client._resolve_path("/medicines/search"))
    assert str(joined) == "https://api.example.com/proxy/v1/medicines/search"


def test_mcp_tenant_propagation_and_concurrent_isolation() -> None:
    import asyncio
    from starlette.applications import Starlette
    from starlette.responses import JSONResponse
    from starlette.routing import Route

    from app.security import McpHttpSecurityMiddleware, ShortLivedJwtProvider

    http_jwt_secret = "host-to-mcp-hs256-secret-32-chars-minimum!!"
    upstream_secret = "upstream-secret-32-characters-minimum!!"
    cfg = load_config(
        {
            "MCP_TRANSPORT": "streamable-http",
            "MCP_HTTP_JWT_SECRET": http_jwt_secret,
            "MCP_HTTP_JWT_ISSUER": "pharma-ai-host",
            "MCP_HTTP_JWT_AUDIENCE": "pharma-mcp-server",
            "PHARMA_API_AUTH_MODE": "jwt",
            "PHARMA_API_JWT_SECRET": upstream_secret,
            "PHARMA_API_TENANT_ID": "99999999-9999-9999-9999-999999999999",
            "PHARMA_API_USER_SUBJECT": "fallback-svc",
        }
    )
    provider = ShortLivedJwtProvider(cfg)

    async def _echo_claims(_request):
        await asyncio.sleep(0.01)
        tok = provider.get_token()
        decoded = jwt.decode(tok, upstream_secret, algorithms=["HS256"], audience=cfg.api_jwt_audience, issuer=cfg.api_jwt_issuer)
        return JSONResponse({"sub": decoded["sub"], "tenant_id": decoded["tenant_id"]})

    app = Starlette(routes=[Route("/probe", _echo_claims, methods=["GET"])])
    app.add_middleware(McpHttpSecurityMiddleware, config=cfg)

    now = int(time.time())
    jwt_a = jwt.encode(
        {"iss": "pharma-ai-host", "aud": "pharma-mcp-server", "sub": "doc-a", "tenant_id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "iat": now, "exp": now + 60},
        http_jwt_secret,
        algorithm="HS256",
    )
    jwt_b = jwt.encode(
        {"iss": "pharma-ai-host", "aud": "pharma-mcp-server", "sub": "doc-b", "tenant_id": "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", "iat": now, "exp": now + 60},
        http_jwt_secret,
        algorithm="HS256",
    )

    async def _run_concurrent():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:3001") as ac:
            ra, rb = await asyncio.gather(
                ac.get("/probe", headers={"Authorization": f"Bearer {jwt_a}"}),
                ac.get("/probe", headers={"Authorization": f"Bearer {jwt_b}"}),
            )
            assert ra.json() == {"sub": "doc-a", "tenant_id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"}
            assert rb.json() == {"sub": "doc-b", "tenant_id": "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"}
            # Subsequent un-tenanted fallback should never inherit doc-a or doc-b
            assert provider.get_token()
            fallback_claims = jwt.decode(provider.get_token(), upstream_secret, algorithms=["HS256"], audience=cfg.api_jwt_audience, issuer=cfg.api_jwt_issuer)
            assert fallback_claims["tenant_id"] == "99999999-9999-9999-9999-999999999999"

    asyncio.run(_run_concurrent())


def test_jwt_cache_key_includes_scopes_and_source_prompt_renders() -> None:
    from app.security import _CALLER_CLAIMS, ShortLivedJwtProvider

    secret = "upstream-jwt-secret-at-least-32-chars-long!!"
    cfg = load_config({"PHARMA_API_JWT_SECRET": secret})
    provider = ShortLivedJwtProvider(cfg)

    tok_read = _CALLER_CLAIMS.set(
        {"sub": "u1", "tenant_id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "role": "reader", "scopes": ["pharma:read"]}
    )
    try:
        t1 = provider.get_token()
    finally:
        _CALLER_CLAIMS.reset(tok_read)

    tok_write = _CALLER_CLAIMS.set(
        {"sub": "u1", "tenant_id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "role": "reader", "scopes": ["pharma:read", "pharma:write"]}
    )
    try:
        t2 = provider.get_token()
    finally:
        _CALLER_CLAIMS.reset(tok_write)

    assert t1 != t2
    c1 = jwt.decode(t1, secret, algorithms=["HS256"], audience=cfg.api_jwt_audience, issuer=cfg.api_jwt_issuer)
    c2 = jwt.decode(t2, secret, algorithms=["HS256"], audience=cfg.api_jwt_audience, issuer=cfg.api_jwt_issuer)
    assert c1["scopes"] == ["pharma:read"]
    assert c2["scopes"] == ["pharma:read", "pharma:write"]


@pytest.mark.anyio
async def test_rest_client_timeout_and_granular_retry_policy() -> None:
    base_env = {
        "PHARMA_API_BASE_URL": "http://127.0.0.1:8000/v1",
        "PHARMA_API_AUTH_MODE": "api_key",
        "PHARMA_API_KEY": "test-api-key",
        "PHARMA_API_TENANT_ID": "11111111-1111-1111-1111-111111111111",
        "PHARMA_API_TIMEOUT_MS": "15000",
        "PHARMA_API_RETRY_ATTEMPTS": "1",
    }

    # 1. Verify connect timeout cap while keeping overall 15s timeout
    default_client = PharmaRestApiClient(load_config(base_env))
    try:
        assert default_client._client.timeout == httpx.Timeout(15.0, connect=5.0)
    finally:
        await default_client.aclose()

    short_client = PharmaRestApiClient(load_config({**base_env, "PHARMA_API_TIMEOUT_MS": "2000"}))
    try:
        assert short_client._client.timeout == httpx.Timeout(2.0, connect=2.0)
    finally:
        await short_client.aclose()

    cfg = load_config(base_env)

    # 2. Exceptions/responses that must NEVER retry on GET
    no_retry_cases = [
        (httpx.ReadTimeout("read timed out"), 504, "gateway_timeout"),
        (httpx.WriteTimeout("write timed out"), 504, "gateway_timeout"),
        (httpx.PoolTimeout("pool exhausted"), 503, "upstream_pool_exhausted"),
        (httpx.ReadError("socket reset mid-read"), 503, "upstream_unavailable"),
        (httpx.WriteError("socket reset mid-write"), 503, "upstream_unavailable"),
    ]
    for exc_obj, expected_status, expected_code in no_retry_cases:
        calls = 0

        def _fail_once(request: httpx.Request, *, _exc: Exception = exc_obj) -> httpx.Response:
            nonlocal calls
            calls += 1
            raise _exc

        async with httpx.AsyncClient(transport=httpx.MockTransport(_fail_once)) as hc:
            client = PharmaRestApiClient(cfg, http_client=hc)
            with pytest.raises(UpstreamApiError) as err:
                await client.request_json("GET", "/medicines/search", params={"q": "Dolo"})
            assert calls == 1, f"{type(exc_obj).__name__} should not be retried"
            assert err.value.status_code == expected_status
            assert err.value.error_code == expected_code

    # HTTP 504 must NOT retry
    calls_504 = 0

    def _http_504(_request: httpx.Request) -> httpx.Response:
        nonlocal calls_504
        calls_504 += 1
        return httpx.Response(504, json={"error": {"code": "gateway_timeout", "message": "Timed out"}})

    async with httpx.AsyncClient(transport=httpx.MockTransport(_http_504)) as hc:
        client = PharmaRestApiClient(cfg, http_client=hc)
        with pytest.raises(UpstreamApiError) as err504:
            await client.request_json("GET", "/medicines/search", params={"q": "Dolo"})
        assert calls_504 == 1
        assert err504.value.status_code == 504

    # 3. ConnectTimeout / ConnectError / HTTP 503 SHOULD retry once on GET and recover
    for retry_trigger in (
        httpx.ConnectTimeout("connect timed out"),
        httpx.ConnectError("connection refused"),
        httpx.Response(503, json={"error": {"code": "service_unavailable", "message": "Busy"}}),
    ):
        attempts_seen = 0

        def _recover_on_second(request: httpx.Request, *, _trig=retry_trigger) -> httpx.Response:
            nonlocal attempts_seen
            attempts_seen += 1
            if attempts_seen == 1:
                if isinstance(_trig, Exception):
                    raise _trig
                return _trig
            return httpx.Response(200, json={"items": [{"ok": True}]})

        async with httpx.AsyncClient(transport=httpx.MockTransport(_recover_on_second)) as hc:
            client = PharmaRestApiClient(cfg, http_client=hc)
            res = await client.request_json("GET", "/medicines/search", params={"q": "Dolo"})
            assert attempts_seen == 2
            assert res == {"items": [{"ok": True}]}

    # 4. POST must never retry even on ConnectTimeout
    post_calls = 0

    def _post_connect_timeout(_request: httpx.Request) -> httpx.Response:
        nonlocal post_calls
        post_calls += 1
        raise httpx.ConnectTimeout("connect timed out")

    async with httpx.AsyncClient(transport=httpx.MockTransport(_post_connect_timeout)) as hc:
        client = PharmaRestApiClient(cfg, http_client=hc)
        with pytest.raises(UpstreamApiError) as post_err:
            await client.request_json("POST", "/clinical/check-regimen", json_body={"items": []})
        assert post_calls == 1
        assert post_err.value.status_code == 504
        assert post_err.value.error_code == "gateway_timeout"
