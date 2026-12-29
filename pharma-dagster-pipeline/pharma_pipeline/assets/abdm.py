"""ABDM/CDCI Dagster assets: R2 (abdm/raw/) -> Postgres (`abdm.*`) -> Silver (`silver_abdm.*`)."""

from pathlib import Path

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

from bronze.abdm_r2upload import DEFAULT_ABDM_DIR, load_abdm_to_postgres, upload_abdm_raw_to_r2
from pharma_pipeline.constants import POSTGRES_POOL
from pharma_pipeline.resources import PostgresResource, R2Resource
from silver.abdm_dlt import run_abdm_silver
from silver.schema_hints import DEFAULT_MAX_ERROR_RATE, SilverQualityGateError

__all__ = [
    "AbdmIngestConfig",
    "AbdmSilverConfig",
    "abdm_raw_in_r2",
    "abdm_in_postgres",
    "silver_abdm_tables",
]


class AbdmIngestConfig(Config):
    data_dir: str = str(DEFAULT_ABDM_DIR)
    truncate_first: bool = False


class AbdmSilverConfig(Config):
    abdm_schema: str = "abdm"
    silver_schema: str = "silver_abdm"
    max_error_rate: float = DEFAULT_MAX_ERROR_RATE


@asset(
    group_name="abdm",
    kinds={"python", "r2"},
    description="Uploads ABDM/CDCI *Master.txt files and schema.sql to R2 (abdm/raw/).",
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
    kinds={"python", "postgres"},
    description="Loads ABDM/CDCI *Master.txt files into PostgreSQL `abdm.*` tables.",
)
def abdm_in_postgres(
    context: AssetExecutionContext,
    config: AbdmIngestConfig,
    postgres: PostgresResource,
) -> MaterializeResult:
    load_abdm_to_postgres(
        config.data_dir,
        dsn=postgres.dsn,
        truncate_first=config.truncate_first,
    )
    context.log.info("Loaded ABDM tables into PostgreSQL schema 'abdm'.")
    return MaterializeResult(metadata={"data_dir": MetadataValue.text(str(Path(config.data_dir)))})


@asset(
    group_name="abdm",
    deps=[abdm_in_postgres],
    pool=POSTGRES_POOL,
    retry_policy=RetryPolicy(max_retries=2, delay=30, backoff=Backoff.EXPONENTIAL),
    kinds={"python", "postgres"},
    description="Normalizes `abdm.*` records into `silver_abdm.*` with quarantine & quality gate.",
)
def silver_abdm_tables(
    context: AssetExecutionContext,
    config: AbdmSilverConfig,
    postgres: PostgresResource,
) -> MaterializeResult:
    try:
        stats = run_abdm_silver(
            pg_dsn=postgres.dsn,
            abdm_schema=config.abdm_schema,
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