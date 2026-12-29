"""Integration tests for Silver Dagster asset execution & Silver->Gold quality gating."""

from __future__ import annotations

from dagster import AssetCheckSeverity, MaterializeResult, build_asset_context

from pharma_pipeline.assets import silver as silver_assets
from pharma_pipeline.resources import PostgresResource
from tests.conftest import FakeR2Resource


def test_silver_asset_materializes_and_emits_check(monkeypatch, fake_r2: FakeR2Resource):
    captured = {}

    def fake_run_dlt_silver(**kwargs):
        captured.update(kwargs)
        return {
            "dataset": "pharma",
            "source_key": f"s3://test-bucket/{kwargs['s3_key']}",
            "source_etag": "etag-99",
            "records_read": 100,
            "normalized": 98,
            "submitted": 98,
            "unchanged": 0,
            "quarantined": 2,
            "duplicates": 0,
            "conflicting_duplicates": 0,
            "quarantine_pruned": 0,
            "error_rate": 0.02,
            "with_image": 50,
            "with_verified_image": 50,
            "with_mrp": 98,
            "loads_ids": ["load-1"],
            "inserted": 98,
            "updated": 0,
            "postgres_rows_written": 98,
            "postgres_total_rows": 98,
        }

    monkeypatch.setattr(silver_assets, "run_dlt_silver", fake_run_dlt_silver)

    pg = PostgresResource(dsn="postgresql://user:pass@localhost:5432/db")
    ctx = build_asset_context(partition_key="part_01")
    cfg = silver_assets.SilverRunConfig(r2_json_key="1mg/partitions/part_01.json", warn_error_rate=0.01)

    result = silver_assets.silver_postgres_medicines(ctx, cfg, fake_r2, pg)
    assert isinstance(result, MaterializeResult)
    assert captured["s3_bucket"] == "test-bucket"
    assert captured["s3_key"] == "1mg/partitions/part_01.json"
    assert result.metadata["source_etag"].value == "etag-99"
    assert result.metadata["submitted_records"] == 98

    # error_rate=0.02 > warn_error_rate=0.01 -> warning check emitted (not passed)
    assert len(result.check_results) == 1
    assert result.check_results[0].passed is False
    assert result.check_results[0].severity == AssetCheckSeverity.WARN
