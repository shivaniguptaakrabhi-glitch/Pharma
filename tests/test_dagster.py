"""Dagster definition sanity tests: silver/gold, shard partitions, inline check, 2 jobs."""

import json
from unittest.mock import patch

from dagster import StaticPartitionsDefinition

from pharma_pipeline import defs
from pharma_pipeline.assets.gold import gold_child_tables, gold_medicines, gold_quality_check
from pharma_pipeline.assets.silver import SHARDS_PARTITIONS, silver_postgres_medicines


def test_dagster_defs_structure():
    graph = defs.resolve_asset_graph()
    asset_keys = {k.to_user_string() for k in graph.get_all_asset_keys()}
    assert asset_keys == {
        "silver_postgres_medicines",
        "gold_medicines",
        "gold_child_tables",
    }

    assert isinstance(SHARDS_PARTITIONS, StaticPartitionsDefinition)
    assert SHARDS_PARTITIONS.get_partition_keys() == [f"part_{i:02d}" for i in range(1, 11)]
    assert silver_postgres_medicines.partitions_def == SHARDS_PARTITIONS
    assert gold_medicines.partitions_def is None
    assert gold_child_tables.partitions_def is None

    # Blocking asset checks stop downstream execution on failure
    assert next(iter(silver_postgres_medicines.check_specs)).blocking is True
    assert next(iter(gold_quality_check.check_specs)).blocking is True

    # Only 2 jobs, no schedules, no sensors
    silver_job = defs.resolve_job_def("silver_job")
    gold_job = defs.resolve_job_def("gold_job")
    assert silver_job.partitions_def == SHARDS_PARTITIONS
    assert gold_job.partitions_def is None
    assert len(defs.jobs) == 2
    assert not (defs.schedules or [])
    assert not (defs.sensors or [])


def test_silver_job_single_partition_in_process_pass_and_high_error_fail(monkeypatch, tmp_path):
    for k in ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_BUCKET_NAME", "DATABASE_URL"):
        monkeypatch.setenv(k, "dummy")

    part_file = tmp_path / "part_01.json"
    part_file.write_text(json.dumps([{"medicine_id": "1mg_1", "medicineName": "Dolo"}]), encoding="utf-8")

    ok_stats = {
        "normalized": 20,
        "unchanged": 0,
        "submitted": 20,
        "quarantined": 0,
        "dlt_normalized_rows": 20,
        "dlt_quarantine_rows": 0,
        "inserted": 20,
        "updated": 0,
        "postgres_rows_written": 20,
        "postgres_total_rows": 20,
        "loads_ids": ["load_1"],
        "errors": 0,
        "with_image": 1,
        "with_verified_image": 0,
        "with_mrp": 20,
        "dataset": "pharma",
    }
    silver_job = defs.resolve_job_def("silver_job")
    with patch("pharma_pipeline.assets.silver.run_dlt_silver", return_value=ok_stats):
        res_ok = silver_job.execute_in_process(
            partition_key="part_01",
            run_config={"ops": {"silver_postgres_medicines": {"config": {"use_r2_source": False, "json_path": str(part_file)}}}},
        )
    assert res_ok.success is True
    evals_ok = res_ok.get_asset_check_evaluations()
    assert len(evals_ok) == 1
    assert evals_ok[0].passed is True

    # >5% bad records (2 errors out of 20 total = 10%) -> check fails
    bad_stats = dict(ok_stats, normalized=18, errors=2, quarantined=2)
    with patch("pharma_pipeline.assets.silver.run_dlt_silver", return_value=bad_stats):
        res_bad = silver_job.execute_in_process(
            partition_key="part_01",
            run_config={"ops": {"silver_postgres_medicines": {"config": {"use_r2_source": False, "json_path": str(part_file)}}}},
            raise_on_error=False,
        )
    evals_bad = res_bad.get_asset_check_evaluations()
    assert len(evals_bad) == 1
    assert evals_bad[0].passed is False
    assert evals_bad[0].metadata["error_rate"].value == 0.1
