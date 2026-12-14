"""Silver-stage partitioned Dagster asset and blocking check: R2 partitions -> streaming dlt PostgreSQL."""

import logging
from pathlib import Path
from typing import Any

from dagster import (
    AssetCheckResult,
    AssetCheckSpec,
    AssetExecutionContext,
    Backoff,
    Config,
    MetadataValue,
    Output,
    RetryPolicy,
    StaticPartitionsDefinition,
    asset,
)

from pharma_pipeline.resources import PostgresResource, R2Resource
from silver.dlt_loader import run_dlt_silver

SILVER_PARTITIONS = StaticPartitionsDefinition([f"part_{i:02d}" for i in range(1, 11)])
SHARDS_PARTITIONS = SILVER_PARTITIONS
logger = logging.getLogger(__name__)


class SilverRunConfig(Config):
    """Optional overrides when running a Silver partition from R2 or local disk."""

    use_r2_source: bool = True
    json_path: str = ""
    r2_json_key: str = ""
    loader_file_format: str = "csv"
    hash_chunk_size: int = 2000
    max_error_rate: float | None = 0.05


@asset(
    group_name="silver",
    partitions_def=SILVER_PARTITIONS,
    check_specs=[
        AssetCheckSpec(
            name="silver_quality_check",
            asset="silver_postgres_medicines",
            blocking=True,
        )
    ],
    retry_policy=RetryPolicy(max_retries=3, delay=30, backoff=Backoff.EXPONENTIAL),
    pool="silver_postgres",
)
def silver_postgres_medicines(
    context: AssetExecutionContext,
    config: SilverRunConfig,
    r2: R2Resource,
    postgres: PostgresResource,
):
    """Incrementally parse one Bronze partition, load into Postgres via dlt, and emit partition check."""
    partition_id = context.partition_key
    r2_key = config.r2_json_key or r2.partition_json_key(partition_id)
    default_local = Path(f"output/partitions/{partition_id}.json")
    legacy_local = Path(f"output/shards/{partition_id}.json")
    resolved_local = default_local if (default_local.exists() or not legacy_local.exists()) else legacy_local
    local_path = None if config.use_r2_source else Path(config.json_path or resolved_local)
    s3_client = r2.get_client() if config.use_r2_source else None

    stats = run_dlt_silver(
        s3_bucket=r2.bucket_name if config.use_r2_source else None,
        s3_key=r2_key if config.use_r2_source else None,
        input_path=local_path,
        s3_image_prefix=r2.image_prefix() if config.use_r2_source else None,
        errors_path=Path(f"output/normalize_errors_{partition_id}.jsonl"),
        dataset_name=postgres.silver_schema,
        pg_dsn=postgres.dsn,
        hash_chunk_size=config.hash_chunk_size,
        pipelines_dir=str(Path("output/.dlt_pipelines") / partition_id),
        public_base_url=r2.public_base_url,
        max_error_rate=config.max_error_rate,
        loader_file_format=config.loader_file_format or None,
        s3_client=s3_client,
    )
    meta: dict[str, Any] = {
        "partition": MetadataValue.text(partition_id),
        "normalized_records": stats["normalized"],
        "duplicates_skipped": stats.get("duplicates", 0),
        "conflicting_duplicates": stats.get("conflicting_duplicates", 0),
        "unchanged_skipped": stats["unchanged"],
        "submitted_records": stats["submitted"],
        "quarantined_records": stats["quarantined"],
        "quarantine_pruned": stats.get("quarantine_pruned", 0),
        "dlt_normalized_rows": stats["dlt_normalized_rows"],
        "dlt_quarantine_rows": stats["dlt_quarantine_rows"],
        "validation_errors": stats["errors"],
        "with_image": stats["with_image"],
        "with_verified_image": stats.get("with_verified_image", 0),
        "with_mrp": stats["with_mrp"],
        "source_key": MetadataValue.text(str(stats.get("source_key") or "")),
        "source_etag": MetadataValue.text(str(stats.get("source_etag") or "")),
        "postgres_schema": MetadataValue.text(stats["dataset"]),
    }
    if stats.get("inserted") is not None:
        meta["inserted"] = stats["inserted"]
        meta["updated"] = stats["updated"]
        meta["postgres_rows_written"] = stats["postgres_rows_written"]
        meta["postgres_total_rows"] = stats["postgres_total_rows"]

    ok = stats["normalized"]
    err = stats["errors"]
    quarantined = stats.get("quarantined", err)
    logger.info("Silver partition %s loaded: normalized=%d unchanged=%d", partition_id, ok, stats.get("unchanged", 0))
    if quarantined > 0:
        logger.warning("Silver partition %s quarantined %d records (errors=%d)", partition_id, quarantined, err)
    yield Output(stats, metadata=meta)
    total = ok + err
    error_rate = (err / total) if total > 0 else 1.0
    passed = ok > 0 and error_rate < 0.05
    check_meta: dict[str, Any] = {
        "partition": MetadataValue.text(partition_id),
        "normalized": ok,
        "unchanged": stats.get("unchanged", 0),
        "submitted": stats.get("submitted", ok),
        "quarantined": stats.get("quarantined", err),
        "dlt_normalized_rows": stats.get("dlt_normalized_rows", 0),
        "errors": err,
        "error_rate": round(error_rate, 4),
        "with_image": stats["with_image"],
        "with_verified_image": stats.get("with_verified_image", 0),
        "with_mrp": stats["with_mrp"],
    }
    if stats.get("inserted") is not None:
        check_meta["inserted"] = stats["inserted"]
        check_meta["updated"] = stats["updated"]
        check_meta["postgres_rows_written"] = stats["postgres_rows_written"]

    yield AssetCheckResult(
        passed=passed,
        check_name="silver_quality_check",
        metadata=check_meta,
    )
