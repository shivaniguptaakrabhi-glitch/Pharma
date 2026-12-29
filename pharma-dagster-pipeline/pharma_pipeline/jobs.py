"""Jobs for manual / UI-launched runs. Production triggering is done by the sensors (see sensors.py)."""

from dagster import AssetSelection, define_asset_job

from pharma_pipeline.assets.bronze import (
    bronze_mapped_urls,
    bronze_r2_partitions,
    crawled_data_file,
    images_in_r2,
    medicines_in_postgres,
    partitions_in_r2,
    raw_data_in_r2,
)
from pharma_pipeline.assets.abdm import abdm_in_postgres, abdm_raw_in_r2, silver_abdm_tables
from pharma_pipeline.assets.gold import gold_child_tables, gold_medicines, gold_v2_catalog
from pharma_pipeline.assets.hospital import hospital_raw_in_r2, silver_hospital_tables
from pharma_pipeline.assets.silver import silver_postgres_medicines
from pharma_pipeline.constants import (
    BRONZE_CYCLE_JOB_NAME,
    BRONZE_JOB_NAME,
    BRONZE_MAP_JOB_NAME,
    BRONZE_POOL,
    GOLD_JOB_NAME,
    POSTGRES_POOL,
    RUN_RETRY_ONLY_ON_CRASH_TAGS,
    SILVER_JOB_NAME,
)

_BRONZE_JOB_TAGS = {
    **RUN_RETRY_ONLY_ON_CRASH_TAGS,
    "dagster/concurrency_key": BRONZE_POOL,
}

_POSTGRES_JOB_TAGS = {
    **RUN_RETRY_ONLY_ON_CRASH_TAGS,
    "dagster/concurrency_key": POSTGRES_POOL,
}

bronze_map_job = define_asset_job(
    name=BRONZE_MAP_JOB_NAME,
    selection=AssetSelection.assets(bronze_mapped_urls),
    tags=_BRONZE_JOB_TAGS,
)

bronze_job = define_asset_job(
    name=BRONZE_JOB_NAME,
    selection=AssetSelection.assets(bronze_r2_partitions),
    tags=_BRONZE_JOB_TAGS,
)

silver_job = define_asset_job(
    name=SILVER_JOB_NAME,
    selection=AssetSelection.assets(silver_postgres_medicines),
    tags=_POSTGRES_JOB_TAGS,
)

gold_job = define_asset_job(
    name=GOLD_JOB_NAME,
    selection=AssetSelection.assets(gold_medicines, gold_child_tables, gold_v2_catalog),
    tags=_POSTGRES_JOB_TAGS,
)

bronze_upload_job = define_asset_job(
    name="bronze_upload_job",
    selection=AssetSelection.assets(raw_data_in_r2, medicines_in_postgres, images_in_r2, partitions_in_r2),
    tags=_BRONZE_JOB_TAGS,
)

bronze_cycle_job = define_asset_job(
    name=BRONZE_CYCLE_JOB_NAME,
    selection=AssetSelection.assets(
        bronze_mapped_urls, crawled_data_file, raw_data_in_r2, medicines_in_postgres, images_in_r2, partitions_in_r2
    ),
    tags=_BRONZE_JOB_TAGS,
)

abdm_job = define_asset_job(
    name="abdm_job",
    selection=AssetSelection.assets(abdm_raw_in_r2, abdm_in_postgres, silver_abdm_tables),
    tags=_POSTGRES_JOB_TAGS,
)

hospital_job = define_asset_job(
    name="hospital_job",
    selection=AssetSelection.assets(hospital_raw_in_r2, silver_hospital_tables),
    tags=_POSTGRES_JOB_TAGS,
)

gold_v2_job = define_asset_job(
    name="gold_v2_job",
    selection=AssetSelection.assets(gold_v2_catalog),
    tags=_POSTGRES_JOB_TAGS,
)