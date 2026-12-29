"""Tenant-scoped Hospital Formulary Dagster assets: R2 (hospital/raw/) -> Silver (`silver_hospital.*`)."""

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

from bronze.hospital_ingest import upload_hospital_raw_to_r2
from pharma_pipeline.constants import POSTGRES_POOL
from pharma_pipeline.resources import PostgresResource, R2Resource
from silver.hospital_loader import run_hospital_silver
from silver.schema_hints import DEFAULT_MAX_ERROR_RATE, SilverQualityGateError

__all__ = [
    "HospitalIngestConfig",
    "hospital_raw_in_r2",
    "silver_hospital_tables",
]


class HospitalIngestConfig(Config):
    file_path: str = ""
    tenant_id: str = "11111111-1111-1111-1111-111111111111"
    tenant_code: str = "hospital-a"
    tenant_name: str = "Hospital A Demo"
    silver_schema: str = "silver_hospital"
    max_error_rate: float = DEFAULT_MAX_ERROR_RATE


@asset(
    group_name="hospital",
    kinds={"python", "r2"},
    description="Uploads tenant-scoped hospital formulary CSV/JSON snapshot to R2 (hospital/raw/<tenant_code>/).",
)
def hospital_raw_in_r2(
    context: AssetExecutionContext,
    config: HospitalIngestConfig,
    r2: R2Resource,
) -> MaterializeResult:
    if not config.file_path.strip():
        context.log.info("No hospital file_path configured; skipping R2 upload.")
        return MaterializeResult(metadata={"skipped": True})
    res = upload_hospital_raw_to_r2(
        config.file_path,
        tenant_code=config.tenant_code,
        bucket=r2.bucket_name,
        s3_client=r2.get_client(),
    )
    return MaterializeResult(metadata={"uri": MetadataValue.text(res["uri"]), "sha256": MetadataValue.text(res["sha256"])})


@asset(
    group_name="hospital",
    deps=[hospital_raw_in_r2],
    pool=POSTGRES_POOL,
    retry_policy=RetryPolicy(max_retries=2, delay=30, backoff=Backoff.EXPONENTIAL),
    kinds={"python", "postgres"},
    description="Normalizes tenant-scoped hospital formulary items into `silver_hospital.*` with quarantine & quality gate.",
)
def silver_hospital_tables(
    context: AssetExecutionContext,
    config: HospitalIngestConfig,
    postgres: PostgresResource,
) -> MaterializeResult:
    if not config.file_path.strip():
        context.log.info("No hospital file_path configured; skipping Hospital Silver load.")
        return MaterializeResult(metadata={"skipped": True})
    try:
        stats = run_hospital_silver(
            file_path=config.file_path,
            tenant_id=config.tenant_id,
            tenant_code=config.tenant_code,
            tenant_name=config.tenant_name,
            pg_dsn=postgres.dsn,
            silver_schema=config.silver_schema,
            max_error_rate=config.max_error_rate,
        )
    except SilverQualityGateError as exc:
        raise Failure(str(exc), metadata=exc.stats, allow_retries=False) from exc

    return MaterializeResult(
        metadata={
            "tenant_code": MetadataValue.text(stats["tenant_code"]),
            "records_read": stats["records_read"],
            "valid_records": stats["valid_records"],
            "quarantined": stats["quarantined"],
            "error_rate": MetadataValue.float(stats["error_rate"]),
        }
    )
