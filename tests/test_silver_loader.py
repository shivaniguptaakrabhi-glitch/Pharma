"""Behavioural tests for silver.dlt_loader against a real PostgreSQL (and moto-mocked R2)."""

from __future__ import annotations

import copy
import json
import logging
import os
from pathlib import Path

import boto3
import psycopg
import pytest
from dlt.pipeline.exceptions import PipelineStepFailed
from moto import mock_aws

from silver.dlt_loader import (
    EXPLICIT_COLUMNS,
    SilverLockError,
    SilverQualityGateError,
    _SilverDb,
    run_dlt_silver,
)

SAMPLE = Path(__file__).resolve().parent.parent / "output" / "1mg_data.json"


def _dsn() -> str | None:
    dsn = os.getenv("TEST_DATABASE_URL") or os.getenv("DATABASE_URL")
    return dsn if dsn and "dummy" not in dsn else None


@pytest.fixture
def pg(tmp_path):
    dsn = _dsn()
    if not dsn:
        pytest.skip("Set TEST_DATABASE_URL or DATABASE_URL for live Postgres tests")
    schema = f"test_silver_loader_{os.getpid()}"
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")

    def load(records, name="part_01.json", **kw):
        path = tmp_path / name
        path.write_text(json.dumps(records), encoding="utf-8")
        kw.setdefault("s3_image_prefix", None)
        return run_dlt_silver(
            input_path=path,
            errors_path=tmp_path / "errs.jsonl",
            dataset_name=schema,
            pg_dsn=dsn,
            pipelines_dir=str(tmp_path / "dlt"),
            **kw,
        )

    def query(sql: str):
        with psycopg.connect(dsn, autocommit=True) as c:
            return c.execute(sql).fetchall()

    yield dsn, schema, load, query
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")


def _recs(n: int) -> list[dict]:
    return copy.deepcopy(json.loads(SAMPLE.read_text(encoding="utf-8"))[:n])


def test_insert_unchanged_update_counts_and_reconciliation(pg):
    _, schema, load, query = pg
    recs = _recs(30)
    s1 = load(recs)
    assert (s1["inserted"], s1["updated"], s1["submitted"], s1["postgres_rows_written"]) == (30, 0, 30, 30)

    s2 = load(recs)
    assert (s2["unchanged"], s2["submitted"], s2["inserted"], s2["updated"]) == (30, 0, 0, 0)
    assert s2["loads_ids"] == [] or s2["postgres_rows_written"] == 0

    recs[0]["mrp"] = "999.5"
    s3 = load(recs)
    assert (s3["submitted"], s3["updated"], s3["inserted"], s3["unchanged"]) == (1, 1, 0, 29)
    assert query(f"SELECT mrp FROM {schema}.medicines WHERE medicine_id = '{recs[0]['medicine_id']}'")[0][0] == 999.5
    # merge replaces child rows together with the parent: no orphans, no duplicates
    assert (
        query(
            f"SELECT COUNT(*) FROM {schema}.medicines__ingredients i LEFT JOIN {schema}.medicines m "
            "ON m._dlt_id = i._dlt_parent_id WHERE m._dlt_id IS NULL"
        )[0][0]
        == 0
    )


def test_duplicates_identical_skipped_conflicting_quarantined_first_wins(pg):
    _, schema, load, query = pg
    recs = _recs(50)
    first_mrp = recs[1]["mrp"]
    conflicting = copy.deepcopy(recs[1])
    conflicting["mrp"] = "1.11"
    recs += [copy.deepcopy(recs[2]), conflicting]
    stats = load(recs)
    assert stats["normalized"] == 50
    assert stats["duplicates"] == 1
    assert stats["conflicting_duplicates"] == 1
    assert stats["quarantined"] == 1
    assert float(query(f"SELECT mrp FROM {schema}.medicines WHERE medicine_id = '{recs[1]['medicine_id']}'")[0][0]) == float(first_mrp)
    qrows = query(f"SELECT validation_errors::text FROM {schema}.quarantine_medicines")
    assert len(qrows) == 1 and "duplicate_medicine_id" in qrows[0][0]


def test_stale_quarantine_rows_are_pruned_when_the_file_is_fixed(pg):
    _, schema, load, query = pg
    good = _recs(40)
    stats = load(good + [{"medicine_id": "  ", "medicineName": "bad"}])
    assert stats["quarantined"] == 1
    assert query(f"SELECT COUNT(*) FROM {schema}.quarantine_medicines")[0][0] == 1
    stats = load(good)
    assert stats["quarantine_pruned"] == 1
    assert query(f"SELECT COUNT(*) FROM {schema}.quarantine_medicines")[0][0] == 0


def test_quality_gate_trips_before_anything_is_written_and_next_run_is_clean(pg, caplog):
    _, schema, load, query = pg
    good = _recs(20)
    load(good)
    bad_partition = copy.deepcopy(good[:10]) + [{"medicine_id": "", "medicineName": f"b{i}"} for i in range(10)]
    bad_partition[0]["mrp"] = "12345"  # would be an update if the partition were loaded
    with pytest.raises(SilverQualityGateError, match="10/20"):
        load(bad_partition)
    assert query(f"SELECT to_regclass('{schema}.quarantine_medicines')")[0][0] is None  # gate rows never reached Postgres
    assert float(query(f"SELECT mrp FROM {schema}.medicines WHERE medicine_id = '{good[0]['medicine_id']}'")[0][0]) != 12345.0

    with pytest.raises(SilverQualityGateError, match="no records"):
        load([])

    # nothing pending afterwards: the next healthy load works and reports no abort
    with caplog.at_level(logging.WARNING, logger="silver.dlt_loader"):
        stats = load(good)
    assert stats["unchanged"] == 20
    assert not any("Aborting pending" in rec.message for rec in caplog.records)

    # the gate can be disabled explicitly (e.g. for a deliberate partial repair run)
    stats = load(bad_partition, max_error_rate=None)
    assert stats["quarantined"] == 10 and stats["submitted"] == 1


def test_writer_lock_blocks_a_second_loader_on_the_same_dataset(pg):
    dsn, schema, load, _ = pg
    with _SilverDb(dsn, schema) as holder:
        holder.acquire_writer_lock()
        with pytest.raises(SilverLockError):
            load(_recs(3))
    assert load(_recs(3))["submitted"] == 3  # released when the holder disconnects


def test_data_type_flip_in_an_undeclared_field_fails_loudly(pg):
    _, schema, load, query = pg
    first = _recs(3)
    first[0]["brand_new_field"] = 7
    load(first)
    second = _recs(3)
    second[1]["brand_new_field"] = "not-a-number"  # bigint column receives text: would become brand_new_field__v_text
    with pytest.raises(PipelineStepFailed):
        load(second)
    cols = {
        r[0]
        for r in query(
            f"SELECT column_name FROM information_schema.columns WHERE table_schema='{schema}' AND table_name='medicines'"
        )
    }
    assert not any("__v_" in c for c in cols)
    assert "brand_new_field" in cols  # new columns still evolve


def test_all_real_sample_columns_are_declared_and_typed(pg):
    _, schema, load, query = pg
    load(_recs(500))
    cols = {
        r[0]
        for r in query(
            f"SELECT column_name FROM information_schema.columns WHERE table_schema='{schema}' AND table_name='medicines'"
        )
    }
    undeclared = {c for c in cols if not c.startswith("_dlt_") and c not in EXPLICIT_COLUMNS}
    assert undeclared == set(), f"source fields without an explicit column hint: {undeclared}"


def test_csv_loader_file_format_produces_identical_rows(pg):
    dsn, schema, load, query = pg
    recs = _recs(60)
    load(recs)
    a = query(f"SELECT medicine_id, mrp::text, fact_box::text, source_last_updated::text FROM {schema}.medicines ORDER BY 1")
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(f"DROP SCHEMA {schema} CASCADE")
    load(recs, name="part_csv.json", loader_file_format="csv")
    b = query(f"SELECT medicine_id, mrp::text, fact_box::text, source_last_updated::text FROM {schema}.medicines ORDER BY 1")
    assert a == b


@mock_aws
def test_r2_source_records_etag_uses_injected_client_and_missing_key_is_unwrapped(tmp_path, monkeypatch):
    dsn = _dsn()
    if not dsn:
        pytest.skip("Set TEST_DATABASE_URL or DATABASE_URL for live Postgres tests")
    for k in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(k, "test")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    for k in (
        "R2_ACCESS_KEY_ID",
        "R2_SECRET_ACCESS_KEY",
        "R2_ACCOUNT_ID",
        "R2_ENDPOINT_URL",
        "S3_ENDPOINT_URL",
        "AWS_ENDPOINT_URL",
        "AWS_ENDPOINT_URL_S3",
    ):
        monkeypatch.delenv(k, raising=False)

    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="pharma-bucket")
    recs = _recs(5)
    s3.put_object(Bucket="pharma-bucket", Key="tata-1mg/partitions/part_01.json", Body=json.dumps(recs).encode())
    schema = f"test_silver_loader_r2_{os.getpid()}"
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    common = dict(
        s3_bucket="pharma-bucket",
        s3_image_prefix=None,
        errors_path=tmp_path / "e.jsonl",
        dataset_name=schema,
        pg_dsn=dsn,
        pipelines_dir=str(tmp_path / "dlt"),
        s3_client=s3,
    )
    try:
        stats = run_dlt_silver(s3_key="tata-1mg/partitions/part_01.json", **common)
        assert stats["submitted"] == 5
        assert stats["source_key"] == "s3://pharma-bucket/tata-1mg/partitions/part_01.json"
        assert stats["source_etag"] and len(stats["source_etag"]) >= 16
        with pytest.raises(Exception) as exc:
            run_dlt_silver(s3_key="tata-1mg/partitions/part_99.json", **common)
        assert exc.type.__name__ == "ClientError"  # not wrapped in PipelineStepFailed
    finally:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
