"""Unit tests for gold/migrate.py, gold/build_tables.py, and pharma_pipeline/assets/gold.py."""

from __future__ import annotations

import pytest
from dagster import AssetCheckResult, build_asset_context

from gold.builders.build_tables import GOLD_BUSINESS_TABLES
from gold.ops.migrate import list_migration_files, render_migration_sql
from pharma_pipeline.assets import gold as gold_assets
from pharma_pipeline.resources import PostgresResource


def test_gold_business_tables_and_migrations_present():
    assert len(GOLD_BUSINESS_TABLES) == 10
    files = list_migration_files()
    assert len(files) >= 4
    assert [f.name for f in files[:4]] == [
        "0001_initial_gold_schema.sql",
        "0002_add_gold_uuid.sql",
        "0003_normalized_10_gold_tables.sql",
        "0004_add_image_storage_url.sql",
    ]


def test_render_migration_sql_rewrites_custom_schema_and_validates():
    raw = "CREATE SCHEMA IF NOT EXISTS gold;\nCREATE TABLE gold.medicines (id TEXT);\nWHERE schemaname = 'gold';"
    rendered = render_migration_sql(raw, "gold_test")
    assert "CREATE SCHEMA IF NOT EXISTS gold_test;" in rendered
    assert "CREATE TABLE gold_test.medicines" in rendered
    assert "schemaname = 'gold_test'" in rendered

    with pytest.raises(ValueError):
        render_migration_sql(raw, "bad-schema;DROP")


def test_gold_assets_and_quality_checks(monkeypatch):
    monkeypatch.setattr(
        gold_assets,
        "sync_gold_medicines",
        lambda **_kwargs: {
            "row_count": 100,
            "silver_count": 100,
            "inserted": 10,
            "updated": 5,
            "unchanged": 85,
            "deleted": 0,
            "confirm_silver_complete": False,
            "migrations_applied": ["0001_initial_gold_schema"],
            "schema": "gold",
        },
    )
    called_role = {}
    monkeypatch.setattr(gold_assets, "ensure_api_readonly_role", lambda **kw: called_role.update(kw))
    monkeypatch.setattr(
        gold_assets,
        "sync_gold_child_tables",
        lambda **_kwargs: {"schema": "gold", "tables": {"medicine_uses": {"row_count": 50}}},
    )
    monkeypatch.setattr(
        gold_assets,
        "check_gold_integrity",
        lambda **_kwargs: {
            "passed": True,
            "business_table_count": 10,
            "silver_count": 100,
            "gold_count": 100,
            "distinct_medicine_ids": 100,
            "bad_mrp_count": 0,
            "bad_price_per_unit_count": 0,
            "missing_updated_at": 0,
            "null_rates": {},
            "violations": [],
        },
    )
    monkeypatch.setattr(
        gold_assets,
        "check_gold_child_integrity",
        lambda **_kwargs: {
            "passed": True,
            "duplicate_safety_topics": 0,
            "child_checks": {"medicine_uses": {"gold_count": 50}},
            "violations": [],
        },
    )

    pg = PostgresResource(dsn="postgresql://user:pass@localhost:5432/db")

    ctx1 = build_asset_context()
    res1 = gold_assets.gold_medicines(ctx1, gold_assets.GoldSyncConfig(), pg)
    assert res1["row_count"] == 100
    assert called_role["role_name"] == "pharma_api_ro"

    ctx2 = build_asset_context()
    res2 = gold_assets.gold_child_tables(ctx2, pg)
    assert res2["tables"]["medicine_uses"]["row_count"] == 50

    chk1 = gold_assets.gold_quality_check(pg)
    assert isinstance(chk1, AssetCheckResult) and chk1.passed is True

    chk2 = gold_assets.gold_child_quality_check(pg)
    assert isinstance(chk2, AssetCheckResult) and chk2.passed is True
