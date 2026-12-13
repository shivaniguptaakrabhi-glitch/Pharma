"""Dagster jobs for Silver (partitioned by shard) and Gold stages."""

from dagster import AssetSelection, define_asset_job

from pharma_pipeline.assets.gold import gold_child_tables, gold_medicines
from pharma_pipeline.assets.silver import silver_postgres_medicines

silver_job = define_asset_job(
    name="silver_job",
    selection=AssetSelection.assets(silver_postgres_medicines),
    tags={"dagster/concurrency_key": "silver_postgres"},
)

gold_job = define_asset_job(
    name="gold_job",
    selection=AssetSelection.assets(gold_medicines, gold_child_tables),
    tags={"dagster/concurrency_key": "gold_postgres"},
)
