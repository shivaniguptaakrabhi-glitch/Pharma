"""Silver-stage dlt loader for tenant-scoped hospital formulary files -> `silver_hospital.*`."""

from __future__ import annotations

import logging
import os
import tempfile
from pathlib import Path
from typing import Any
from uuid import UUID

import dlt
from dotenv import load_dotenv

from bronze.hospital_ingest import iter_hospital_raw_records
from silver.hospital_normalize import normalize_hospital_record
from silver.pg_ops import _SilverDb, configure_dlt_postgres_env
from silver.schema_hints import DEFAULT_MAX_ERROR_RATE, SilverQualityGateError

load_dotenv()
logger = logging.getLogger(__name__)


def run_hospital_silver(
    *,
    file_path: str | Path,
    tenant_id: str,
    tenant_code: str,
    tenant_name: str,
    pg_dsn: str | None = None,
    silver_schema: str = "silver_hospital",
    max_error_rate: float = DEFAULT_MAX_ERROR_RATE,
) -> dict[str, Any]:
    """Normalize and load one tenant's hospital formulary file into `silver_hospital.*` via dlt."""
    dsn = configure_dlt_postgres_env(pg_dsn)
    if not dsn:
        raise ValueError("DATABASE_URL or pg_dsn is required for Hospital Silver load.")
    clean_tenant_id = str(UUID(str(tenant_id).strip()))

    records: list[dict[str, Any]] = []
    quarantine: list[dict[str, Any]] = []
    total_read = 0

    for raw in iter_hospital_raw_records(file_path):
        total_read += 1
        try:
            records.append(normalize_hospital_record(raw, default_tenant_id=clean_tenant_id))
        except Exception as exc:
            quarantine.append(
                {
                    "tenant_id": str(raw.get("tenant_id") or clean_tenant_id),
                    "local_drug_code": str(raw.get("local_drug_code") or raw.get("local_code") or "") or None,
                    "error_message": str(exc),
                    "raw_payload": dict(raw),
                }
            )

    error_rate = round(len(quarantine) / max(total_read, 1), 6)
    stats: dict[str, Any] = {
        "silver_schema": silver_schema,
        "tenant_id": clean_tenant_id,
        "tenant_code": tenant_code.strip().lower(),
        "records_read": total_read,
        "valid_records": len(records),
        "quarantined": len(quarantine),
        "error_rate": error_rate,
    }

    with _SilverDb(dsn, f"{silver_schema}_{clean_tenant_id}") as lock_db:
        lock_db.acquire_writer_lock()
        tenant_tag = clean_tenant_id.replace("-", "")[:12]
        pipelines_dir = os.path.join(tempfile.gettempdir(), f"pharma_hospital_dlt_{silver_schema}_{tenant_tag}")
        pipeline = dlt.pipeline(
            pipeline_name=f"pharma_hospital_silver_{silver_schema}_{tenant_tag}",
            destination="postgres",
            dataset_name=silver_schema,
            pipelines_dir=pipelines_dir,
        )

        if total_read == 0 or (max_error_rate is not None and error_rate > max_error_rate):
            if quarantine:
                @dlt.resource(name="hospital_quarantine", write_disposition="append", columns={"raw_payload": {"data_type": "json"}})
                def _q_only():
                    yield from quarantine

                pipeline.run([_q_only])
            raise SilverQualityGateError(
                f"Hospital Silver quality gate failed: read={total_read} quarantined={len(quarantine)} error_rate={error_rate}",
                stats=stats,
            )

        tenant_row = {
            "tenant_id": clean_tenant_id,
            "tenant_code": tenant_code.strip().lower(),
            "tenant_name": tenant_name.strip(),
        }

        @dlt.resource(name="hospital_tenants", write_disposition="merge", primary_key="tenant_id")
        def r_tenants():
            yield tenant_row

        @dlt.resource(
            name="hospital_formulary_items",
            write_disposition="merge",
            primary_key=["tenant_id", "local_drug_code"],
            columns={
                "tenant_id": {"data_type": "text"},
                "local_drug_code": {"data_type": "text"},
                "local_name": {"data_type": "text"},
                "normalized_name": {"data_type": "text"},
                "generic_name": {"data_type": "text"},
                "strength_raw": {"data_type": "text"},
                "strength_value": {"data_type": "decimal"},
                "strength_unit": {"data_type": "text"},
                "strength_mg": {"data_type": "decimal"},
                "dose_form": {"data_type": "text"},
                "release_characteristic": {"data_type": "text"},
                "manufacturer": {"data_type": "text"},
                "formulary_status": {"data_type": "text"},
                "is_active": {"data_type": "bool"},
                "abdm_generic_sctid": {"data_type": "bigint"},
                "tata_1mg_id": {"data_type": "text"},
                "mrp": {"data_type": "decimal"},
                "contract_price": {"data_type": "decimal"},
                "stock_qty": {"data_type": "bigint"},
                "reorder_level": {"data_type": "bigint"},
                "aliases": {"data_type": "json"},
                "raw_hash": {"data_type": "text"},
                "row_hash": {"data_type": "text"},
            },
        )
        def r_formulary():
            yield from records

        resources: list[Any] = [r_tenants, r_formulary]
        if quarantine:
            @dlt.resource(name="hospital_quarantine", write_disposition="append", columns={"raw_payload": {"data_type": "json"}})
            def r_quarantine():
                yield from quarantine

            resources.append(r_quarantine)

        load_info = pipeline.run(resources)
        load_info.raise_on_failed_jobs()

    logger.info("Hospital Silver dlt load complete: %s", stats)
    return stats
