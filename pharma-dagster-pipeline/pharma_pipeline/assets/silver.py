"""Silver asset: one partition per Bronze shard in R2 -> typed PostgreSQL tables via dlt.

Failure model (so retries only happen when retrying can help):
  * transient (R2/Postgres/network, writer lock held)  -> raised as-is  -> RetryPolicy (exponential, jittered)
  * permanent (bad shard, missing key, quality gate, schema-contract violation, count mismatch)
                                                       -> Failure(allow_retries=False) -> fails fast, visible in the UI
The quality gate lives inside the loader and trips BEFORE anything is committed to Postgres.
"""

import os
from pathlib import Path
from typing import Any

import botocore.exceptions
from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetExecutionContext,
    Backoff,
    Config,
    Failure,
    Jitter,
    MaterializeResult,
    MetadataValue,
    RetryPolicy,
    asset,
)
from dlt.pipeline.exceptions import PipelineStepFailed
from pharma_pipeline.assets.bronze import partitions_in_r2
from pharma_pipeline.constants import (
    POSTGRES_POOL,
    SHARDS_PARTITIONS,
    SILVER_ASSET_KEY,
    SILVER_CHECK_NAME,
)
from pharma_pipeline.resources import PostgresResource, R2Resource
from silver.dlt.dlt_loader import (
    DEFAULT_MAX_ERROR_RATE,
    SilverLoadError,
    SilverLockError,
    run_dlt_silver,
)
from silver.normalization.normalize import JSONStreamError

__all__ = ["SHARDS_PARTITIONS", "SilverRunConfig", "silver_postgres_medicines"]

_MISSING_KEY_CODES = {"404", "NoSuchKey", "NotFound", "NoSuchBucket"}


class SilverRunConfig(Config):
    """Optional launchpad overrides for one Silver partition."""

    use_r2_source: bool = True
    json_path: str = ""  # local file, used when use_r2_source is False
    r2_json_key: str = ""  # explicit R2 key (the sensor passes the exact object it observed)
    max_error_rate: float = DEFAULT_MAX_ERROR_RATE  # above this share of invalid records the shard is NOT loaded
    warn_error_rate: float = 0.01  # above this the check reports a (non-blocking) warning
    loader_file_format: str = "csv"


def _output_dir() -> Path:
    return Path(os.getenv("PHARMA_OUTPUT_DIR", "output"))


def _as_failure(exc: BaseException, shard_id: str) -> Failure | None:
    """Return a non-retryable Failure for permanent errors, or None when the error may be transient."""
    if isinstance(exc, SilverLockError):
        return None
    if isinstance(exc, botocore.exceptions.ClientError):
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in _MISSING_KEY_CODES:
            return Failure(f"Shard {shard_id}: R2 object not found ({code}).", allow_retries=False)
        return None
    if isinstance(exc, JSONStreamError):
        return Failure(f"Shard {shard_id} is not valid JSON/JSONL: {exc}", allow_retries=False)
    if isinstance(exc, SilverLoadError):  # quality gate, reconciliation mismatch
        metadata = {k: MetadataValue.json(v) if isinstance(v, (dict, list)) else v for k, v in getattr(exc, "stats", {}).items() if v is not None}
        return Failure(f"Shard {shard_id}: {exc}", metadata=metadata, allow_retries=False)
    if isinstance(exc, PipelineStepFailed) and exc.step in ("extract", "normalize"):
        # Connection/R2 errors are unwrapped by the loader, so what is left here is data or schema-contract problems.
        return Failure(f"Shard {shard_id}: dlt {exc.step} step failed: {exc.exception!r}", allow_retries=False)
    return None


@asset(
    group_name="silver",
    key=SILVER_ASSET_KEY,
    deps=[partitions_in_r2],
    partitions_def=SHARDS_PARTITIONS,
    check_specs=[
        AssetCheckSpec(
            name=SILVER_CHECK_NAME,
            asset=SILVER_ASSET_KEY,
            description=(
                "Warns when the last loaded shard had more invalid records than warn_error_rate. The hard limit is "
                "enforced by the loader before commit; per-shard history is in each materialization's metadata."
            ),
        )
    ],
    retry_policy=RetryPolicy(max_retries=3, delay=30, backoff=Backoff.EXPONENTIAL, jitter=Jitter.PLUS_MINUS),
    pool=POSTGRES_POOL,
    kinds={"dlt", "postgres"},
    description="Bronze shard from R2, validated, hash-deduplicated and merged into the Silver schema with dlt.",
)
def silver_postgres_medicines(
    context: AssetExecutionContext,
    config: SilverRunConfig,
    r2: R2Resource,
    postgres: PostgresResource,
) -> MaterializeResult:
    shard_id = context.partition_key
    out = _output_dir()
    use_r2 = config.use_r2_source
    part_local = out / "partitions" / f"{shard_id}.json"
    legacy_local = out / "shards" / f"{shard_id}.json"
    default_local = part_local if (part_local.exists() or not legacy_local.exists()) else legacy_local
    local_input = None if use_r2 else (Path(config.json_path) if config.json_path else default_local)
    try:
        stats = run_dlt_silver(
            s3_bucket=r2.bucket_name if use_r2 else None,
            s3_key=(config.r2_json_key or r2.shard_json_key(shard_id)) if use_r2 else None,
            input_path=local_input,
            s3_image_prefix=r2.image_prefix() if use_r2 else None,
            errors_path=out / f"normalize_errors_{shard_id}.jsonl",
            dataset_name=postgres.silver_schema,
            pg_dsn=postgres.dsn,
            pipelines_dir=str(out / ".dlt_pipelines" / shard_id),
            public_base_url=r2.resolved_public_base_url(),
            s3_client=r2.get_client() if use_r2 else None,
            max_error_rate=config.max_error_rate,
            loader_file_format=config.loader_file_format or None,
        )
    except Exception as exc:  # noqa: BLE001 - classified below; anything unknown stays retryable
        failure = _as_failure(exc, shard_id)
        if failure is not None:
            raise failure from exc
        raise

    context.log.info(
        "Shard %s: read=%d submitted=%d unchanged=%d quarantined=%d duplicates=%d",
        shard_id, stats["records_read"], stats["submitted"], stats["unchanged"], stats["quarantined"], stats["duplicates"],
    )
    if stats["quarantined"] or stats["duplicates"]:
        context.log.warning(
            "Shard %s: %d quarantined (%d conflicting duplicates), %d identical duplicates skipped",
            shard_id, stats["quarantined"], stats["conflicting_duplicates"], stats["duplicates"],
        )

    metadata: dict[str, Any] = {
        "shard": MetadataValue.text(shard_id),
        "source_key": MetadataValue.text(str(stats["source_key"])),
        "source_etag": MetadataValue.text(stats["source_etag"] or ""),  # read by r2_shards_sensor
        "records_read": stats["records_read"],
        "normalized_records": stats["normalized"],
        "unchanged_skipped": stats["unchanged"],
        "submitted_records": stats["submitted"],
        "quarantined_records": stats["quarantined"],
        "duplicate_records": stats["duplicates"],
        "conflicting_duplicates": stats["conflicting_duplicates"],
        "quarantine_pruned": stats["quarantine_pruned"],
        "error_rate": MetadataValue.float(stats["error_rate"]),
        "with_image": stats["with_image"],
        "with_verified_image": stats["with_verified_image"],
        "with_mrp": stats["with_mrp"],
        "postgres_schema": MetadataValue.text(stats["dataset"]),
        "dlt_load_ids": MetadataValue.json(stats["loads_ids"]),
    }
    for key in ("inserted", "updated", "postgres_rows_written"):
        if stats.get(key) is not None:
            metadata[key] = stats[key]
    if stats.get("postgres_total_rows") is not None:
        metadata["dagster/row_count"] = stats["postgres_total_rows"]

    error_rate = stats["error_rate"]
    return MaterializeResult(
        metadata=metadata,
        check_results=[
            AssetCheckResult(
                check_name=SILVER_CHECK_NAME,
                passed=error_rate <= config.warn_error_rate,
                severity=AssetCheckSeverity.WARN,  # informational: the hard gate already ran before the load
                metadata={
                    "shard": MetadataValue.text(shard_id),
                    "error_rate": MetadataValue.float(error_rate),
                    "warn_error_rate": MetadataValue.float(config.warn_error_rate),
                    "max_error_rate": MetadataValue.float(config.max_error_rate),
                    "normalized": stats["normalized"],
                    "quarantined": stats["quarantined"],
                    "duplicates": stats["duplicates"],
                },
            )
        ],
    )
