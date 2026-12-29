"""Dagster Definitions entry point for the Tata 1mg Bronze -> Silver -> Gold pipeline."""

from dagster import Definitions

from pharma_pipeline.assets.bronze import (
    bronze_mapped_urls,
    bronze_r2_partitions,
    crawled_data_file,
    images_in_r2,
    medicines_in_postgres,
    partitions_in_r2,
    raw_data_in_r2,
)
from pharma_pipeline.assets.gold import (
    gold_child_quality_check,
    gold_child_tables,
    gold_medicines,
    gold_quality_check,
    gold_v2_catalog,
    gold_v2_quality_check,
)
from pharma_pipeline.assets.hospital import hospital_raw_in_r2, silver_hospital_tables
from pharma_pipeline.assets.silver import silver_postgres_medicines
from pharma_pipeline.jobs import (
    abdm_job,
    bronze_cycle_job,
    bronze_job,
    bronze_map_job,
    bronze_upload_job,
    gold_job,
    gold_v2_job,
    hospital_job,
    silver_job,
)
from pharma_pipeline.resources import PostgresResource, R2Resource
from pharma_pipeline.schedules import bronze_crawl_schedule
from pharma_pipeline.sensors import (
    bronze_automation_sensor,
    bronze_cycle_sensor,
    gold_automation_sensor,
    r2_shards_sensor,
)
from pharma_pipeline.assets.abdm import abdm_in_postgres, abdm_raw_in_r2, silver_abdm_tables
defs = Definitions(
    assets=[
        bronze_mapped_urls,
        bronze_r2_partitions,
        crawled_data_file,
        raw_data_in_r2,
        medicines_in_postgres,
        images_in_r2,
        partitions_in_r2,
        silver_postgres_medicines,
        gold_medicines,
        gold_child_tables,
        gold_v2_catalog,
        abdm_raw_in_r2,
        abdm_in_postgres,
        silver_abdm_tables,
        hospital_raw_in_r2,
        silver_hospital_tables,
    ],
    asset_checks=[gold_quality_check, gold_child_quality_check, gold_v2_quality_check],
    resources={
        "r2": R2Resource(),
        "postgres": PostgresResource(),
    },
    jobs=[
        bronze_map_job,
        bronze_job,
        bronze_cycle_job,
        bronze_upload_job,
        silver_job,
        gold_job,
        gold_v2_job,
        abdm_job,
        hospital_job,
    ],
    schedules=[
        bronze_crawl_schedule,
    ],
    sensors=[
        bronze_automation_sensor,
        bronze_cycle_sensor,
        r2_shards_sensor,
        gold_automation_sensor,
    ],
)
