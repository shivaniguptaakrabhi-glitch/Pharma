"""Dagster Definitions entry point for the Tata 1mg Silver -> Gold pipeline."""

from dagster import Definitions

from pharma_pipeline.assets.gold import (
    gold_child_quality_check,
    gold_child_tables,
    gold_medicines,
    gold_quality_check,
)
from pharma_pipeline.assets.silver import silver_postgres_medicines
from pharma_pipeline.jobs import gold_job, silver_job
from pharma_pipeline.resources import PostgresResource, R2Resource
from pharma_pipeline.sensors import r2_partitions_sensor, silver_to_gold_sensor

defs = Definitions(
    assets=[
        silver_postgres_medicines,
        gold_medicines,
        gold_child_tables,
    ],
    asset_checks=[gold_quality_check, gold_child_quality_check],
    resources={
        "r2": R2Resource(),
        "postgres": PostgresResource(),
    },
    jobs=[
        silver_job,
        gold_job,
    ],
    sensors=[
        r2_partitions_sensor,
        silver_to_gold_sensor,
    ],
)
