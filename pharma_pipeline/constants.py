"""Names shared by assets, jobs and sensors (one definition = no typo-induced silent mismatches)."""

from dagster import AssetKey, StaticPartitionsDefinition

SHARDS_PARTITIONS = StaticPartitionsDefinition([f"part_{i:02d}" for i in range(1, 11)])

# Silver and Gold write to / read from the same Postgres, so they share ONE pool (limit comes from dagster.yaml).
# Gold can therefore never run while a Silver shard is being merged, and vice versa.
POSTGRES_POOL = "pharma_postgres"

SILVER_ASSET_KEY = AssetKey("silver_postgres_medicines")
SILVER_JOB_NAME = "silver_job"
GOLD_JOB_NAME = "gold_job"
SILVER_CHECK_NAME = "silver_quality_check"

# Run-level retries (dagster.yaml) must only cover crashed run workers (e.g. OOM); step failures are handled by
# RetryPolicy / non-retryable Failures. This tag turns the step-failure retries of the run retry daemon off.
RUN_RETRY_ONLY_ON_CRASH_TAGS = {"dagster/retry_on_asset_or_op_failure": "false"}
