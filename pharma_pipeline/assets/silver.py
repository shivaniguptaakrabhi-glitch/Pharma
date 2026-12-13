"""Silver-stage partitioned Dagster asset and checks: R2 shards -> streaming dlt PostgreSQL."""

from pathlib import Path
from typing import Any

from dagster import (
    AssetCheckResult,
    AssetExecutionContext,
    Backoff,
    Config,
    MetadataValue,
    RetryPolicy,
    StaticPartitionsDefinition,
    asset,
    asset_check,
)

from pharma_pipeline.resources import PostgresResource, R2Resource
from silver.dlt_loader import run_dlt_silver

SHARDS_PARTITIONS = StaticPartitionsDefinition([f"part_{i:02d}" for i in range(1, 11)])


class SilverRunConfig(Config):
    """Optional overrides when running a Silver shard from R2 or local disk."""

    use_r2_source: bool = True
    json_path: str = ""
    r2_json_key: str = ""


@asset(
    group_name="silver",
    partitions_def=SHARDS_PARTITIONS,
    retry_policy=RetryPolicy(max_retries=3, delay=30, backoff=Backoff.EXPONENTIAL),
    op_tags={"dagster/concurrency_key": "silver_postgres"},
)
def silver_postgres_medicines(
    context: AssetExecutionContext,
    config: SilverRunConfig,
    r2: R2Resource,
    postgres: PostgresResource,
) -> dict[str, Any]:
    """Incrementally parse one Bronze shard and stream validated records into Postgres via dlt."""
    shard_id = context.partition_key
    r2_key = config.r2_json_key or r2.shard_json_key(shard_id)
    local_path = Path(config.json_path or f"output/shards/{shard_id}.json")

    stats = run_dlt_silver(
        s3_bucket=r2.bucket_name if config.use_r2_source else None,
        s3_key=r2_key if config.use_r2_source else None,
        input_path=local_path,
        s3_image_prefix=r2.image_prefix() if config.use_r2_source else None,
        errors_path=Path(f"output/normalize_errors_{shard_id}.jsonl"),
        dataset_name=postgres.silver_schema,
        pg_dsn=postgres.dsn,
    )
    meta: dict[str, Any] = {
        "shard": MetadataValue.text(shard_id),
        "normalized_records": stats["normalized"],
        "unchanged_skipped": stats["unchanged"],
        "submitted_records": stats["submitted"],
        "quarantined_records": stats["quarantined"],
        "dlt_normalized_rows": stats["dlt_normalized_rows"],
        "dlt_quarantine_rows": stats["dlt_quarantine_rows"],
        "validation_errors": stats["errors"],
        "with_image": stats["with_image"],
        "with_verified_image": stats.get("with_verified_image", 0),
        "with_mrp": stats["with_mrp"],
        "postgres_schema": MetadataValue.text(stats["dataset"]),
    }
    if stats["inserted"] is not None:
        meta["inserted"] = stats["inserted"]
        meta["updated"] = stats["updated"]
        meta["postgres_rows_written"] = stats["postgres_rows_written"]
        meta["postgres_total_rows"] = stats["postgres_total_rows"]
    context.add_output_metadata(meta)
    return stats


@asset_check(asset=silver_postgres_medicines, blocking=True)
def silver_quality_check(silver_postgres_medicines: dict[str, Any]) -> AssetCheckResult:
    """Verify non-empty Silver shard load and validation error rate below 5%."""
    ok = silver_postgres_medicines["normalized"]
    err = silver_postgres_medicines["errors"]
    total = ok + err
    error_rate = (err / total) if total > 0 else 1.0
    passed = ok > 0 and error_rate < 0.05
    meta: dict[str, Any] = {
        "normalized": ok,
        "unchanged": silver_postgres_medicines.get("unchanged", 0),
        "submitted": silver_postgres_medicines.get("submitted", ok),
        "quarantined": silver_postgres_medicines.get("quarantined", err),
        "dlt_normalized_rows": silver_postgres_medicines.get("dlt_normalized_rows", 0),
        "errors": err,
        "error_rate": round(error_rate, 4),
        "with_image": silver_postgres_medicines["with_image"],
        "with_verified_image": silver_postgres_medicines.get("with_verified_image", 0),
        "with_mrp": silver_postgres_medicines["with_mrp"],
    }
    if silver_postgres_medicines.get("inserted") is not None:
        meta["inserted"] = silver_postgres_medicines["inserted"]
        meta["updated"] = silver_postgres_medicines["updated"]
        meta["postgres_rows_written"] = silver_postgres_medicines["postgres_rows_written"]
    return AssetCheckResult(passed=passed, metadata=meta)
