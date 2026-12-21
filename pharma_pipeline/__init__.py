"""Dagster Definitions entry point for the Tata 1mg Bronze -> Silver -> Gold pipeline."""

from dagster import Definitions

from pharma_pipeline.assets.bronze import bronze_mapped_urls, bronze_r2_partitions
from pharma_pipeline.assets.gold import (
    gold_child_quality_check,
    gold_child_tables,
    gold_medicines,
    gold_quality_check,
)
from pharma_pipeline.assets.silver import silver_postgres_medicines
from pharma_pipeline.jobs import bronze_job, bronze_map_job, gold_job, silver_job
from pharma_pipeline.resources import PostgresResource, R2Resource
from pharma_pipeline.schedules import bronze_crawl_schedule
from pharma_pipeline.sensors import (
    bronze_automation_sensor,
    gold_automation_sensor,
    r2_shards_sensor,
    urls_txt_sensor,
)

defs = Definitions(
    assets=[
        bronze_mapped_urls,
        bronze_r2_partitions,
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
        bronze_map_job,
        bronze_job,
        silver_job,
        gold_job,
    ],
    schedules=[
        bronze_crawl_schedule,
    ],
    sensors=[
        bronze_automation_sensor,
        urls_txt_sensor,
        r2_shards_sensor,
        gold_automation_sensor,
    ],
)
