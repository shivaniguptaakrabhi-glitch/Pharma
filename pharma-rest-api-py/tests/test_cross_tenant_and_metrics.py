"""Observability (p50/p95/zero-result alerts) and cross-tenant isolation tests for REST API."""

from __future__ import annotations

import time
from unittest.mock import MagicMock

from fastapi.testclient import TestClient
import jwt

from app.config import load_config
from app.main import create_app
from pharma_core.metrics import CoreMetricsCollector
from pharma_core.security import authenticate_headers


def test_metrics_collector_computes_rates_and_alerts() -> None:
    m = CoreMetricsCollector(p95_alert_ms=100.0, zero_result_alert_rate=0.20, error_alert_rate=0.10)
    for i in range(12):
        m.record_operation(
            operation="medicines:search",
            cache_status="MISS",
            duration_ms=250.0 if i == 11 else 20.0,
            outcome="error" if i < 2 else "ok",
            zero_results=(i < 4),
        )
    snap = m.snapshot()
    assert snap["requests_total"] == 12
    assert snap["zero_result_rate"] == round(4 / 12, 4)
    assert snap["error_rate"] == round(2 / 12, 4)
    assert snap["latency_ms"]["p95"] == 250.0
    codes = {a["code"] for a in snap["alerts"]}
    assert {"high_p95_latency", "high_zero_result_rate", "high_error_rate"} <= codes


def test_rest_metrics_endpoint_and_cross_tenant_jwt_isolation() -> None:
    secret = "test-jwt-secret-at-least-32-chars-long!!"
    cfg = load_config(
        {
            "DATABASE_URL": "postgresql://user:pass@localhost:5432/testdb",
            "JWT_SECRET": secret,
            "JWT_ISSUER": "test-issuer",
            "JWT_AUDIENCE": "test-aud",
            "RATE_LIMIT_PER_MIN": "100",
        }
    )

    repo = MagicMock()
    repo.readiness.return_value = {"status": "ok"}
    repo.list_hospital_formulary.return_value = {"items": [], "total": 0}
    repo.get_min_entitlement_ttl_hours.return_value = None
    repo.get_session_snapshot.return_value = {
        "tenant_id": "11111111-1111-1111-1111-111111111111",
        "role": "analyst",
        "allowed_sources": ["abdm", "tata_1mg", "hospital_a"],
        "allowed_classifications": ["public_catalog", "commercial_licensed", "restricted"],
        "min_entitlement_ttl_hours": None,
    }
    cache = MagicMock()
    cache.enabled = False
    cache.default_ttl_sec = 60

    app = create_app(config=cfg, repo=repo, cache=cache)
    app.state.service.engine.metrics.record_operation(
        operation="medicines:search",
        cache_status="HIT",
        duration_ms=12.5,
        outcome="ok",
        zero_results=False,
    )

    now = int(time.time())
    token_a = jwt.encode(
        {
            "sub": "analyst@hospital-a.org",
            "tenant_id": "11111111-1111-1111-1111-111111111111",
            "role": "analyst",
            "scopes": ["pharma:read"],
            "iss": "test-issuer",
            "aud": "test-aud",
            "iat": now,
            "exp": now + 300,
        },
        secret,
        algorithm="HS256",
    )
    token_b = jwt.encode(
        {
            "sub": "reader@hospital-b.org",
            "tenant_id": "22222222-2222-2222-2222-222222222222",
            "role": "reader",
            "scopes": ["pharma:read"],
            "iss": "test-issuer",
            "aud": "test-aud",
            "iat": now,
            "exp": now + 300,
        },
        secret,
        algorithm="HS256",
    )

    client = TestClient(app)
    assert client.get("/docs").status_code == 404
    assert client.get("/redoc").status_code == 404
    assert client.get("/openapi.json").status_code == 404

    resp = client.get("/v1/metrics", headers={"Authorization": f"Bearer {token_a}"})
    assert resp.status_code == 200
    body = resp.json()
    assert "latency_ms" in body and "zero_result_rate" in body and "alerts" in body

    # Verify Tenant A and Tenant B principals remain strictly isolated
    p_a, _ = authenticate_headers({"authorization": f"Bearer {token_a}"}, cfg)
    p_b, _ = authenticate_headers({"authorization": f"Bearer {token_b}"}, cfg)
    assert p_a.tenant_id == "11111111-1111-1111-1111-111111111111"
    assert p_b.tenant_id == "22222222-2222-2222-2222-222222222222"
    assert p_a.tenant_id != p_b.tenant_id

    # Verify Tenant B HTTP request passes Tenant B's tenant_id (never Tenant A's) to the repository
    resp_b = client.get("/v1/hospital/formulary", headers={"Authorization": f"Bearer {token_b}"})
    assert resp_b.status_code == 200
    assert repo.list_hospital_formulary.call_count == 1
    assert repo.list_hospital_formulary.call_args.kwargs["tenant_id"] == "22222222-2222-2222-2222-222222222222"
