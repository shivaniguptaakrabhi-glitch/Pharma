"""Tenant-scoped Hospital Formulary Dagster assets: R2 (hospital/raw/) -> Silver (`silver_hospital.*`)."""

from pathlib import Path
import tempfile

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

from bronze.hospital.hospital_ingest import (
    download_hospital_raw_from_r2,
    find_latest_hospital_r2_key,
    upload_hospital_raw_to_r2,
)
from pharma_pipeline.constants import POSTGRES_POOL
from pharma_pipeline.resources import PostgresResource, R2Resource
from silver.dlt.hospital_loader import run_hospital_silver
from silver.dlt.schema_hints import DEFAULT_MAX_ERROR_RATE, SilverQualityGateError

__all__ = [
    "HospitalIngestConfig",
    "hospital_raw_in_r2",
    "silver_hospital_tables",
]


class HospitalIngestConfig(Config):
    file_path: str = ""
    r2_key: str = ""
    use_r2_source: bool = True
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
    r2: R2Resource,
) -> MaterializeResult:
    has_local = bool(config.file_path.strip()) and Path(config.file_path.strip()).is_file()
    r2_key = config.r2_key.strip()
    if not has_local and not r2_key and not config.use_r2_source:
        context.log.info("No hospital file_path or r2_key configured; skipping Hospital Silver load.")
        return MaterializeResult(metadata={"skipped": True})
    try:
        if config.use_r2_source and (r2_key or not has_local):
            resolved_key = r2_key or find_latest_hospital_r2_key(
                config.tenant_code,
                bucket=r2.bucket_name,
                s3_client=r2.get_client(),
            )
            with tempfile.TemporaryDirectory(prefix="hospital_r2_") as tmp_dir:
                local_copy = download_hospital_raw_from_r2(
                    resolved_key,
                    Path(tmp_dir) / Path(resolved_key).name,
                    bucket=r2.bucket_name,
                    s3_client=r2.get_client(),
                )
                stats = run_hospital_silver(
                    file_path=local_copy,
                    tenant_id=config.tenant_id,
                    tenant_code=config.tenant_code,
                    tenant_name=config.tenant_name,
                    pg_dsn=postgres.dsn,
                    silver_schema=config.silver_schema,
                    max_error_rate=config.max_error_rate,
                )
        else:
            if not has_local:
                context.log.info("No hospital file_path found; skipping Hospital Silver load.")
                return MaterializeResult(metadata={"skipped": True})
            stats = run_hospital_silver(
                file_path=config.file_path,
                tenant_id=config.tenant_id,
                tenant_code=config.tenant_code,
                tenant_name=config.tenant_name,
                pg_dsn=postgres.dsn,
                silver_schema=config.silver_schema,
                max_error_rate=config.max_error_rate,
            )
    except FileNotFoundError as exc:
        if r2_key or config.file_path.strip():
            raise Failure(f"Configured hospital source not found: {exc}", allow_retries=False) from exc
        context.log.info("No hospital raw file in R2 for %s; skipping Hospital Silver load.", config.tenant_code)
        return MaterializeResult(metadata={"skipped": True})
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
