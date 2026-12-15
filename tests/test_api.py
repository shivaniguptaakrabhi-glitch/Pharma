"""Integration tests for FastAPI endpoints (api.app) against real Postgres Silver & Gold schemas."""

from __future__ import annotations

import json
import os
from pathlib import Path

import psycopg
import pytest
from fastapi.testclient import TestClient

from api.app import create_app
from gold.build_tables import sync_all_gold_tables
from silver.dlt_loader import run_dlt_silver

SAMPLE = Path(__file__).resolve().parent.parent / "output" / "1mg_data.json"


def _dsn() -> str | None:
    dsn = os.getenv("TEST_DATABASE_URL") or os.getenv("DATABASE_URL")
    return dsn if dsn and "dummy" not in dsn else None


@pytest.fixture(scope="module")
def api_client(tmp_path_factory):
    dsn = _dsn()
    if not dsn:
        pytest.skip("Set TEST_DATABASE_URL or DATABASE_URL for live Postgres API tests")

    tmp = tmp_path_factory.mktemp("api_pg")
    pid = os.getpid()
    silver_schema = f"test_api_silver_{pid}"
    gold_schema = f"test_api_gold_{pid}"

    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"DROP SCHEMA IF EXISTS {gold_schema} CASCADE; DROP SCHEMA IF EXISTS {silver_schema} CASCADE;")

    sample_recs = json.loads(SAMPLE.read_text(encoding="utf-8"))[:25]
    # Add 1 quarantined row so /pipeline/silver/quarantine also has data to inspect
    records = sample_recs + [{"medicine_id": "", "medicineName": "Broken Med", "mrp": -10}]
    in_path = tmp / "sample25.json"
    in_path.write_text(json.dumps(records), encoding="utf-8")

    run_dlt_silver(
        input_path=in_path,
        errors_path=tmp / "errs.jsonl",
        dataset_name=silver_schema,
        pg_dsn=dsn,
        pipelines_dir=str(tmp / "dlt"),
        s3_image_prefix=None,
        max_error_rate=None,
    )
    sync_all_gold_tables(
        dsn=dsn,
        silver_schema=silver_schema,
        gold_schema=gold_schema,
        confirm_silver_complete=True,
    )

    app = create_app(dsn=dsn, gold_schema=gold_schema, silver_schema=silver_schema)
    try:
        with TestClient(app) as client:
            yield client, sample_recs
    finally:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f"DROP SCHEMA IF EXISTS {gold_schema} CASCADE; DROP SCHEMA IF EXISTS {silver_schema} CASCADE;")


def test_api_health_stats_and_migrations(api_client):
    client, sample_recs = api_client
    r_root = client.get("/")
    assert r_root.status_code == 200
    assert "docs" not in r_root.json()
    assert client.get("/docs").status_code == 404
    assert client.get("/redoc").status_code == 404
    assert client.get("/openapi.json").status_code == 404

    r_health = client.get("/health")
    assert r_health.status_code == 200
    h = r_health.json()
    assert h["status"] == "ok"
    assert h["gold_tables_found"] == 10
    assert h["gold_medicines_count"] == len(sample_recs)

    r_stats = client.get("/stats")
    assert r_stats.status_code == 200
    st = r_stats.json()
    assert st["silver"]["medicines"] == len(sample_recs)
    assert st["silver"]["quarantine_medicines"] == 1
    assert st["gold"]["medicines"] == len(sample_recs)
    assert len(st["gold"]) == 10

    r_mig = client.get("/migrations")
    assert r_mig.status_code == 200
    versions = [m["version"] for m in r_mig.json()["items"]]
    assert "0003_normalized_10_gold_tables" in versions
    assert "0004_add_image_storage_url" in versions


def test_api_medicines_search_pagination_updated_since_and_detail(api_client):
    client, _ = api_client

    # Keyset cursor pagination across 2 pages
    p1 = client.get("/medicines?limit=10").json()
    assert len(p1["items"]) == 10
    assert p1["has_more"] is True
    assert p1["next_cursor"]

    p2 = client.get(f"/medicines?limit=10&cursor={p1['next_cursor']}").json()
    assert len(p2["items"]) == 10
    assert {r["medicine_id"] for r in p1["items"]}.isdisjoint({r["medicine_id"] for r in p2["items"]})

    # Trigram search + incremental updated-since feed
    first_med = p1["items"][0]
    q_res = client.get(f"/medicines?q={first_med['medicine_name'].split()[0]}").json()
    assert len(q_res["items"]) >= 1

    since_res = client.get("/medicines/updated-since?since=2020-01-01T00:00:00Z&limit=5").json()
    assert len(since_res["items"]) == 5

    # Detail by ID and UUID + 404 checks
    detail = client.get(f"/medicines/{first_med['medicine_id']}")
    assert detail.status_code == 200
    d_json = detail.json()
    assert d_json["medicine_id"] == first_med["medicine_id"]
    assert "ingredients" in d_json

    by_uuid = client.get(f"/medicines/by-uuid/{first_med['medicine_uuid']}")
    assert by_uuid.status_code == 200
    assert by_uuid.json()["medicine_id"] == first_med["medicine_id"]

    assert client.get("/medicines/does_not_exist").status_code == 404
    assert client.get("/medicines/by-uuid/not-a-uuid").status_code == 422


def test_api_all_child_discovery_and_pipeline_endpoints(api_client):
    client, _ = api_client
    all_meds = client.get("/medicines?limit=25").json()["items"]
    med_id = all_meds[0]["medicine_id"]

    for sub in (
        "ingredients",
        "uses",
        "warnings",
        "side-effects",
        "drug-interactions",
        "food-interactions",
        "safety",
        "images",
        "parties",
    ):
        resp = client.get(f"/medicines/{med_id}/{sub}")
        assert resp.status_code == 200
        assert resp.json()["medicine_id"] == med_id
        assert isinstance(resp.json()["items"], list)

    assert client.get("/medicines/missing_id/ingredients").status_code == 404

    # Discovery endpoints
    ings = client.get("/ingredients?limit=5")
    assert ings.status_code == 200 and len(ings.json()["items"]) >= 1
    ing_name = ings.json()["items"][0]["ingredient_name"]
    assert client.get(f"/ingredients/{ing_name}/medicines").status_code == 200

    assert client.get("/therapeutic-classes?limit=5").status_code == 200

    parties = client.get("/parties?limit=5")
    assert parties.status_code == 200 and len(parties.json()["items"]) >= 1
    party_name = parties.json()["items"][0]["party_name"]
    assert client.get(f"/parties/{party_name}/medicines").status_code == 200

    assert client.get(f"/substitutes?medicine_id={med_id}").status_code == 200
    assert client.get("/substitutes").status_code == 400
    assert client.get("/interactions/drugs?limit=5").status_code == 200
    assert client.get("/interactions/safety?interaction_type=Kidney&limit=5").status_code == 200

    # Pipeline diagnostics
    cov = client.get("/pipeline/silver/coverage")
    assert cov.status_code == 200
    assert cov.json()["passed"] is True

    quar = client.get("/pipeline/silver/quarantine")
    assert quar.status_code == 200
    assert len(quar.json()["items"]) == 1

    integ = client.get("/pipeline/gold/integrity")
    assert integ.status_code == 200
    assert integ.json()["passed"] is True
