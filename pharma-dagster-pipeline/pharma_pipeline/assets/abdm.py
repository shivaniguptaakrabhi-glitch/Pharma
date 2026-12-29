"""ABDM/CDCI Dagster assets: R2 (`abdm/raw/`) -> Silver (`silver_abdm.*` via dlt) with zero intermediate Postgres."""

from dagster import (
    AssetExecutionContext,
    Backoff,
    Config,
    Failure,
    MaterializeResult,
    MetadataValue,
    RetryPolicy,
    asset,
)

from bronze.abdm.abdm_r2upload import DEFAULT_ABDM_DIR, upload_abdm_raw_to_r2
from pharma_pipeline.constants import POSTGRES_POOL
from pharma_pipeline.resources import PostgresResource, R2Resource
from silver.dlt.abdm_dlt import run_abdm_silver
from silver.dlt.schema_hints import DEFAULT_MAX_ERROR_RATE, SilverQualityGateError

__all__ = [
    "AbdmIngestConfig",
    "AbdmSilverConfig",
    "abdm_raw_in_r2",
    "silver_abdm_tables",
]


class AbdmIngestConfig(Config):
    data_dir: str = str(DEFAULT_ABDM_DIR)


class AbdmSilverConfig(Config):
    use_r2_source: bool = True
    data_dir: str = str(DEFAULT_ABDM_DIR)
    silver_schema: str = "silver_abdm"
    max_error_rate: float = DEFAULT_MAX_ERROR_RATE


@asset(
    group_name="abdm",
    kinds={"python", "r2"},
    description="Uploads ABDM/CDCI *Master.txt files to R2 (abdm/raw/).",
)
def abdm_raw_in_r2(context: AssetExecutionContext, config: AbdmIngestConfig, r2: R2Resource) -> MaterializeResult:
    uris = upload_abdm_raw_to_r2(
        config.data_dir,
        bucket=r2.bucket_name,
        s3_client=r2.get_client(),
    )
    context.log.info("Uploaded %d ABDM files to R2.", len(uris))
    return MaterializeResult(metadata={"files_uploaded": len(uris), "uris": MetadataValue.json(uris)})


@asset(
    group_name="abdm",
    deps=[abdm_raw_in_r2],
    pool=POSTGRES_POOL,
    retry_policy=RetryPolicy(max_retries=2, delay=30, backoff=Backoff.EXPONENTIAL),
    kinds={"python", "dlt", "postgres"},
    description="Streams ABDM *Master.txt directly from R2, normalizes, and loads `silver_abdm.*` via dlt.",
)
def silver_abdm_tables(
    context: AssetExecutionContext,
    config: AbdmSilverConfig,
    postgres: PostgresResource,
    r2: R2Resource,
) -> MaterializeResult:
    try:
        stats = run_abdm_silver(
            pg_dsn=postgres.dsn,
            data_dir=config.data_dir,
            use_r2_source=config.use_r2_source,
            bucket=r2.bucket_name if config.use_r2_source else None,
            s3_client=r2.get_client() if config.use_r2_source else None,
            silver_schema=config.silver_schema,
            max_error_rate=config.max_error_rate,
        )
    except SilverQualityGateError as exc:
        raise Failure(str(exc), metadata=exc.stats, allow_retries=False) from exc

    context.log.info("ABDM Silver complete: %s", stats)
    return MaterializeResult(
        metadata={
            "silver_schema": MetadataValue.text(stats["silver_schema"]),
            "records_read": stats["records_read"],
            "quarantined": stats["quarantined"],
            "error_rate": MetadataValue.float(stats["error_rate"]),
            "counts": MetadataValue.json(stats["counts"]),
        }
    )
