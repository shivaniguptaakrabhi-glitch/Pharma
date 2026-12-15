"""Jobs for manual / UI-launched runs. Production triggering is done by the sensors (see sensors.py)."""

from dagster import AssetSelection, define_asset_job

from pharma_pipeline.assets.gold import gold_child_tables, gold_medicines
from pharma_pipeline.assets.silver import silver_postgres_medicines
from pharma_pipeline.constants import (
    GOLD_JOB_NAME,
    POSTGRES_POOL,
    RUN_RETRY_ONLY_ON_CRASH_TAGS,
    SILVER_JOB_NAME,
)

_JOB_TAGS = {
    **RUN_RETRY_ONLY_ON_CRASH_TAGS,
    "dagster/concurrency_key": POSTGRES_POOL,
}

silver_job = define_asset_job(
    name=SILVER_JOB_NAME,
    selection=AssetSelection.assets(silver_postgres_medicines),
    tags=_JOB_TAGS,
)

gold_job = define_asset_job(
    name=GOLD_JOB_NAME,
    selection=AssetSelection.assets(gold_medicines, gold_child_tables),
    tags=_JOB_TAGS,
)
