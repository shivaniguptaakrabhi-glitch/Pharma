"""Tests for HS256 JWT authentication, constant-time API keys, tenant pinning, RBAC, and rate limiting."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import jwt
import pytest

from app.auth import authenticate_headers, authorize_principal
from app.config import load_config
from app.errors import PermissionDeniedError, RateLimitExceededError, UnauthenticatedError
from app.rate_limit import RateLimiter
from tests.fakes import FakeRedis, TENANT_A, TENANT_B


def _cfg(**overrides: str):
    env = {
        "AUTH_REQUIRED": "true",
        "REST_API_KEYS": f"reader-key:reader,pinned-key:analyst:{TENANT_A},admin-key:admin,delegate-key:reader:{TENANT_A}:delegate",
        "JWT_SECRET": "test-super-secret-256-bit-signing-key-value",
        "JWT_ISSUER": "https://auth.example.org",
        "JWT_AUDIENCE": "pharma-rest-api",
    }
    env.update(overrides)
    return load_config(env)


def _make_jwt(
    *,
    secret: str = "test-super-secret-256-bit-signing-key-value",
    sub: str = "alice@hospital-a.org",
    tenant_id: str | None = TENANT_A,
    role: str = "reader",
    scopes: list[str] | None = None,
    exp_delta_sec: int = 300,
    iss: str = "https://auth.example.org",
    aud: str = "pharma-rest-api",
) -> str:
    payload: dict[str, object] = {
        "sub": sub,
        "role": role,
        "scopes": scopes if scopes is not None else ["pharma:read"],
        "exp": int((datetime.now(timezone.utc) + timedelta(seconds=exp_delta_sec)).timestamp()),
        "iss": iss,
        "aud": aud,
    }
    if tenant_id is not None:
        payload["tenant_id"] = tenant_id
    return jwt.encode(payload, secret, algorithm="HS256")


def test_jwt_authentication_and_claims() -> None:
    cfg = _cfg()
    tok = _make_jwt()
    principal, req_id = authenticate_headers({"Authorization": f"Bearer {tok}", "X-Request-ID": "req-1"}, cfg)
    assert principal.sub == "alice@hospital-a.org"
    assert principal.tenant_id == TENANT_A
    assert principal.role == "reader"
    assert req_id == "req-1"
    authorize_principal(principal, "reader", "pharma:read")

    with pytest.raises(PermissionDeniedError):
        authorize_principal(principal, "admin", "pharma:read")

    with pytest.raises(PermissionDeniedError):
        authorize_principal(principal, "reader", "pharma:admin")


def test_jwt_rejects_expired_bad_sig_or_missing_tenant() -> None:
    cfg = _cfg()
    with pytest.raises(UnauthenticatedError):
        authenticate_headers({"Authorization": f"Bearer {_make_jwt(exp_delta_sec=-60)}"}, cfg)

    with pytest.raises(UnauthenticatedError):
        authenticate_headers({"Authorization": f"Bearer {_make_jwt(secret='wrong-secret-0000000000000000000000')}"}, cfg)

    with pytest.raises(UnauthenticatedError):
        authenticate_headers({"Authorization": f"Bearer {_make_jwt(tenant_id=None)}"}, cfg)


def test_api_key_authentication_and_pinned_tenant() -> None:
    cfg = _cfg()
    p, _ = authenticate_headers({"X-API-Key": "reader-key", "X-Tenant-ID": TENANT_A, "X-User-Subject": "u1"}, cfg)
    assert p.tenant_id == TENANT_A
    # Non-delegated API keys must ignore caller-supplied X-User-Subject to prevent impersonation
    assert p.sub.startswith("api-key:")
    assert p.role == "reader"

    dp, _ = authenticate_headers({"X-API-Key": "delegate-key", "X-User-Subject": "u1"}, cfg)
    assert dp.tenant_id == TENANT_A
    assert dp.sub == "u1"

    with pytest.raises(UnauthenticatedError):
        authenticate_headers({"X-API-Key": "reader-key"}, cfg)

    with pytest.raises(UnauthenticatedError):
        authenticate_headers({"X-API-Key": "invalid-key", "X-Tenant-ID": TENANT_A}, cfg)

    pinned_p, _ = authenticate_headers({"X-API-Key": "pinned-key"}, cfg)
    assert pinned_p.tenant_id == TENANT_A
    assert pinned_p.role == "analyst"

    with pytest.raises(PermissionDeniedError):
        authenticate_headers({"X-API-Key": "pinned-key", "X-Tenant-ID": TENANT_B}, cfg)


def test_rate_limiter_redis_and_memory_fallback() -> None:
    redis_double = FakeRedis()
    now_ms = [10_000]
    limiter = RateLimiter(2, 60_000, redis_client=redis_double, now_ms_fn=lambda: now_ms[0])

    h1 = limiter.check_or_raise("tenant:a")
    assert h1["X-RateLimit-Limit"] == "2"
    assert h1["X-RateLimit-Remaining"] == "1"

    h2 = limiter.check_or_raise("tenant:a")
    assert h2["X-RateLimit-Remaining"] == "0"

    with pytest.raises(RateLimitExceededError) as exc_info:
        limiter.check_or_raise("tenant:a")
    assert exc_info.value.retry_after_sec >= 1

    # Simulate Redis outage -> degrades seamlessly to thread-safe memory bucket.
    redis_double.fail_mode = True
    hm1 = limiter.check_or_raise("tenant:a")
    hm2 = limiter.check_or_raise("tenant:a")
    assert hm1["X-RateLimit-Remaining"] == "1"
    assert hm2["X-RateLimit-Remaining"] == "0"
    with pytest.raises(RateLimitExceededError):
        limiter.check_or_raise("tenant:a")

    now_ms[0] += 61_000
    assert limiter.check_or_raise("tenant:a")["X-RateLimit-Remaining"] == "1"
