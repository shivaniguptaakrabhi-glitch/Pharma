"""Silver-stage dlt loader: schema evolution, explicit Postgres types, chunked dedup, quarantine."""

from __future__ import annotations

import argparse
import json
import logging
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

import dlt
import psycopg
from dotenv import load_dotenv
from psycopg import sql
from pydantic import ValidationError

from bronze.r2_upload import get_s3_client, list_existing_keys
from silver.normalize import (
    build_image_storage_url,
    compute_content_hash,
    iter_local_records,
    iter_s3_records,
    normalize_record,
)

load_dotenv()
logger = logging.getLogger(__name__)

SILVER_SCHEMA_CONTRACT = {
    "tables": "evolve",
    "columns": "evolve",
    "data_type": "evolve",
}

EXPLICIT_COLUMNS: dict[str, dict[str, Any]] = {
    "medicine_id": {"data_type": "text"},
    "medicine_name": {"data_type": "text"},
    "generic_name": {"data_type": "text"},
    "brand_name": {"data_type": "text"},
    "medicine_type": {"data_type": "text"},
    "dosage_form": {"data_type": "text"},
    "strength": {"data_type": "text"},
    "route_of_administration": {"data_type": "text"},
    "salt_composition": {"data_type": "text"},
    "combination_type": {"data_type": "text"},
    "prescription_required": {"data_type": "bool"},
    "therapeutic_class": {"data_type": "text"},
    "drug_category": {"data_type": "text"},
    "dosage_unit": {"data_type": "text"},
    "habit_forming": {"data_type": "bool"},
    "introduction": {"data_type": "text"},
    "benefits": {"data_type": "text"},
    "description": {"data_type": "text"},
    "mechanism_of_action": {"data_type": "text"},
    "how_to_use": {"data_type": "text"},
    "if_miss": {"data_type": "text"},
    "fact_box": {"data_type": "json"},
    "safety_advise": {"data_type": "json"},
    "alcohol_interaction": {"data_type": "json"},
    "pregnancy_interaction": {"data_type": "json"},
    "lactation_interaction": {"data_type": "json"},
    "driving_interaction": {"data_type": "json"},
    "kidney_interaction": {"data_type": "json"},
    "liver_interaction": {"data_type": "json"},
    "composition_per_unit": {"data_type": "text"},
    "packaging": {"data_type": "text"},
    "package": {"data_type": "text"},
    "pack_quantity": {"data_type": "decimal", "precision": 12, "scale": 4},
    "pack_unit": {"data_type": "text"},
    "packaging_type": {"data_type": "text"},
    "storage": {"data_type": "text"},
    "storage_temperature_min": {"data_type": "decimal", "precision": 12, "scale": 4},
    "storage_temperature_max": {"data_type": "decimal", "precision": 12, "scale": 4},
    "protect_from_light": {"data_type": "bool"},
    "protect_from_moisture": {"data_type": "bool"},
    "product_image_url": {"data_type": "text"},
    "image_s3_key": {"data_type": "text"},
    "image_storage_url": {"data_type": "text"},
    "local_image_path": {"data_type": "text"},
    "manufacturers": {"data_type": "text"},
    "manufacturer_id": {"data_type": "text"},
    "manufacturer_address": {"data_type": "text"},
    "manufacturer_pincode": {"data_type": "text"},
    "marketer_name": {"data_type": "text"},
    "marketer_address": {"data_type": "text"},
    "marketer_pincode": {"data_type": "text"},
    "mrp": {"data_type": "decimal", "precision": 12, "scale": 4},
    "price_currency": {"data_type": "text"},
    "price_per_unit": {"data_type": "decimal", "precision": 12, "scale": 4},
    "availability_status": {"data_type": "text"},
    "source_name": {"data_type": "text"},
    "source_url": {"data_type": "text"},
    "source_product_id": {"data_type": "text"},
    "source_last_updated": {"data_type": "timestamp"},
    "lastupdate": {"data_type": "timestamp"},
    "reviewed_by": {"data_type": "text"},
    "extracted_at": {"data_type": "timestamp"},
    "extraction_version": {"data_type": "text"},
    "content_hash": {"data_type": "text"},
}

NESTED_HINTS = {
    "ingredients": dlt.mark.make_nested_hints(
        columns={
            "ingredient_name": {"data_type": "text"},
            "ingredient_slug": {"data_type": "text"},
            "ingredient_strength_raw": {"data_type": "text"},
            "strength_value": {"data_type": "decimal", "precision": 12, "scale": 4},
            "strength_unit": {"data_type": "text"},
        }
    ),
    "drug_drug_interactions": dlt.mark.make_nested_hints(
        columns={
            "drug": {"data_type": "text"},
            "severity": {"data_type": "text"},
            "route": {"data_type": "text"},
            "effect": {"data_type": "text"},
            "advice": {"data_type": "text"},
        }
    ),
    "food_interactions": dlt.mark.make_nested_hints(
        columns={
            "factor": {"data_type": "text"},
            "severity": {"data_type": "text"},
            "effect": {"data_type": "text"},
            "advice": {"data_type": "text"},
        }
    ),
    "use_of": dlt.mark.make_nested_hints(columns={"value": {"data_type": "text"}}),
    "common_side_effect": dlt.mark.make_nested_hints(columns={"value": {"data_type": "text"}}),
    "warnings_and_precautions": dlt.mark.make_nested_hints(columns={"value": {"data_type": "text"}}),
    "product_images": dlt.mark.make_nested_hints(columns={"value": {"data_type": "text"}}),
}

QUARANTINE_COLUMNS: dict[str, dict[str, Any]] = {
    "quarantine_id": {"data_type": "text"},
    "medicine_id": {"data_type": "text"},
    "source_url": {"data_type": "text"},
    "source_key": {"data_type": "text"},
    "record_index": {"data_type": "bigint"},
    "raw_payload": {"data_type": "json"},
    "validation_errors": {"data_type": "json"},
    "failed_at": {"data_type": "timestamp"},
}


def configure_dlt_postgres_env(pg_dsn: str | None = None) -> str | None:
    """Ensure dlt sees Postgres credentials from --pg-dsn or DATABASE_URL."""
    dsn = pg_dsn or os.getenv("DESTINATION__POSTGRES__CREDENTIALS") or os.getenv("DATABASE_URL")
    if dsn:
        os.environ["DESTINATION__POSTGRES__CREDENTIALS"] = dsn
    return dsn


def _table_has_column(dsn: str, dataset_name: str, table_name: str, column_name: str) -> bool:
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1
                FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s AND column_name = %s
                """,
                (dataset_name, table_name, column_name),
            )
            return cur.fetchone() is not None


def _get_postgres_row_count(dsn: str, dataset_name: str) -> int:
    """Return current row count of `<dataset_name>.medicines` (0 if table does not exist yet)."""
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1
                FROM information_schema.tables
                WHERE table_schema = %s AND table_name = 'medicines'
                """,
                (dataset_name,),
            )
            if not cur.fetchone():
                return 0
            cur.execute(
                sql.SQL("SELECT COUNT(*) FROM {}.medicines").format(sql.Identifier(dataset_name))
            )
            return int(cur.fetchone()[0])


def fetch_chunk_hashes(
    dsn: str,
    dataset_name: str,
    medicine_ids: list[str],
) -> dict[str, str]:
    """Fetch existing content_hash for a bounded chunk of medicine_ids (zero full-table scan)."""
    if not medicine_ids:
        return {}
    if not _table_has_column(dsn, dataset_name, "medicines", "content_hash"):
        return {}
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                sql.SQL(
                    "SELECT medicine_id, content_hash FROM {}.medicines WHERE medicine_id = ANY(%s)"
                ).format(sql.Identifier(dataset_name)),
                (medicine_ids,),
            )
            return {row[0]: (row[1] or "") for row in cur.fetchall()}


def fetch_chunk_image_state(
    dsn: str,
    dataset_name: str,
    medicine_ids: list[str],
) -> dict[str, tuple[str | None, str | None]]:
    """Fetch existing (image_s3_key, image_storage_url) so non-verifying runs never overwrite with NULL."""
    if not medicine_ids or not _table_has_column(dsn, dataset_name, "medicines", "image_s3_key"):
        return {}
    has_storage_url = _table_has_column(dsn, dataset_name, "medicines", "image_storage_url")
    url_sel = sql.SQL("image_storage_url") if has_storage_url else sql.SQL("NULL::TEXT")
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                sql.SQL(
                    "SELECT medicine_id, image_s3_key, {url_sel} FROM {schema}.medicines WHERE medicine_id = ANY(%s)"
                ).format(url_sel=url_sel, schema=sql.Identifier(dataset_name)),
                (medicine_ids,),
            )
            return {row[0]: (row[1], row[2]) for row in cur.fetchall() if row[1] or row[2]}


def _get_postgres_merge_counts(
    dsn: str,
    dataset_name: str,
    loads_ids: list[str],
    before_count: int,
) -> dict[str, int]:
    """Measure actual rows inserted, updated, and present in Postgres after dlt merge."""
    after_count = _get_postgres_row_count(dsn, dataset_name)
    inserted = max(0, after_count - before_count)
    written_by_load = 0
    if loads_ids and after_count > 0 and _table_has_column(dsn, dataset_name, "medicines", "_dlt_load_id"):
        with psycopg.connect(dsn) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    sql.SQL("SELECT COUNT(*) FROM {}.medicines WHERE _dlt_load_id = ANY(%s)").format(
                        sql.Identifier(dataset_name)
                    ),
                    (loads_ids,),
                )
                written_by_load = int(cur.fetchone()[0])
    updated = max(0, written_by_load - inserted)
    return {
        "postgres_total_rows": after_count,
        "postgres_rows_written": written_by_load,
        "inserted": inserted,
        "updated": updated,
    }


def make_silver_resources(
    stream: Iterator[dict[str, Any]],
    *,
    errors_path: Path,
    stats: dict[str, Any],
    s3_image_prefix: str | None = None,
    verified_image_keys: set[str] | None = None,
    dsn: str | None = None,
    dataset_name: str = "pharma",
    hash_chunk_size: int = 2000,
    source_key: str | None = None,
    public_base_url: str | None = None,
) -> tuple[Any, Any]:
    """Build bounded-memory medicines + quarantine_medicines dlt resources."""
    if hash_chunk_size < 1:
        raise ValueError("hash_chunk_size must be >= 1")

    def _flush_chunk(chunk_map: dict[str, dict[str, Any]]) -> Iterator[dict[str, Any]]:
        if not chunk_map:
            return
        med_ids = list(chunk_map.keys())
        existing = fetch_chunk_hashes(dsn, dataset_name, med_ids) if dsn else {}
        preserved_imgs = (
            fetch_chunk_image_state(dsn, dataset_name, med_ids)
            if (dsn and verified_image_keys is None)
            else {}
        )
        for med_id, norm in chunk_map.items():
            if verified_image_keys is None and med_id in preserved_imgs:
                prev_key, prev_url = preserved_imgs[med_id]
                changed_img = False
                if prev_key and not norm.get("image_s3_key"):
                    norm["image_s3_key"] = prev_key
                    changed_img = True
                if not norm.get("image_storage_url"):
                    resolved_url = prev_url or build_image_storage_url(norm.get("image_s3_key"), public_base_url)
                    if resolved_url:
                        norm["image_storage_url"] = resolved_url
                        changed_img = True
                if changed_img:
                    norm["content_hash"] = compute_content_hash(norm)
            if existing.get(med_id) == norm.get("content_hash"):
                stats["unchanged"] += 1
                continue
            stats["submitted"] += 1
            yield norm

    @dlt.resource(
        name="medicines",
        write_disposition="merge",
        primary_key="medicine_id",
        columns=EXPLICIT_COLUMNS,
        nested_hints=NESTED_HINTS,
        schema_contract=SILVER_SCHEMA_CONTRACT,
    )
    def tata_1mg_medicines() -> Iterator[dict[str, Any]]:
        chunk_map: dict[str, dict[str, Any]] = {}
        with errors_path.open("w", encoding="utf-8") as err_f:
            for record_idx, raw in enumerate(stream):
                try:
                    norm = normalize_record(
                        raw,
                        s3_image_prefix=s3_image_prefix,
                        verified_image_keys=verified_image_keys,
                        public_base_url=public_base_url,
                    )
                except ValidationError as exc:
                    stats["errors"] += 1
                    stats["quarantined"] += 1
                    raw_digest = json.dumps(
                        {
                            "medicine_id": raw.get("medicine_id"),
                            "source_url": raw.get("source_url"),
                            "source_key": source_key,
                            "record_index": record_idx,
                            "raw_payload": raw,
                        },
                        sort_keys=True,
                        ensure_ascii=False,
                        default=str,
                    )
                    q_id = str(uuid.uuid5(uuid.NAMESPACE_URL, raw_digest))
                    q_row = {
                        "quarantine_id": q_id,
                        "medicine_id": str(raw.get("medicine_id")) if raw.get("medicine_id") is not None else None,
                        "source_url": str(raw.get("source_url")) if raw.get("source_url") is not None else None,
                        "source_key": source_key,
                        "record_index": record_idx,
                        "raw_payload": raw,
                        "validation_errors": exc.errors(),
                        "failed_at": datetime.now(timezone.utc).isoformat(),
                    }
                    err_f.write(json.dumps(q_row, ensure_ascii=False, default=str) + "\n")
                    continue

                stats["normalized"] += 1
                if norm.get("product_image_url"):
                    stats["with_image"] += 1
                if norm.get("image_s3_key"):
                    stats["with_verified_image"] += 1
                if norm.get("mrp") is not None:
                    stats["with_mrp"] += 1

                chunk_map[norm["medicine_id"]] = norm
                if len(chunk_map) >= hash_chunk_size:
                    yield from _flush_chunk(chunk_map)
                    chunk_map.clear()

        if chunk_map:
            yield from _flush_chunk(chunk_map)
            chunk_map.clear()

    @dlt.resource(
        name="quarantine_medicines",
        write_disposition="merge",
        primary_key="quarantine_id",
        columns=QUARANTINE_COLUMNS,
        schema_contract=SILVER_SCHEMA_CONTRACT,
    )
    def quarantine_medicines() -> Iterator[dict[str, Any]]:
        if not errors_path.exists():
            return
        with errors_path.open("r", encoding="utf-8") as err_f:
            for line in err_f:
                stripped = line.strip()
                if stripped:
                    yield json.loads(stripped)

    return tata_1mg_medicines(), quarantine_medicines()


def run_dlt_silver(
    s3_bucket: str | None = None,
    s3_key: str | None = None,
    input_path: Path | None = Path("output/1mg_data.json"),
    s3_image_prefix: str | None = "tata-1mg/images",
    errors_path: Path = Path("output/normalize_errors.jsonl"),
    dataset_name: str = "pharma",
    pg_dsn: str | None = None,
    input_fmt: str = "auto",
    hash_chunk_size: int = 2000,
    destination: Any = "postgres",
    pipelines_dir: str | None = None,
    public_base_url: str | None = None,
) -> dict[str, Any]:
    """Stream normalized records through dlt with chunked content-hash dedup and quarantine."""
    dsn = configure_dlt_postgres_env(pg_dsn) if destination == "postgres" else pg_dsn
    errors_path.parent.mkdir(parents=True, exist_ok=True)

    before_count = _get_postgres_row_count(dsn, dataset_name) if (dsn and destination == "postgres") else None

    verified_image_keys: set[str] | None = None
    if s3_bucket and s3_image_prefix:
        verified_image_keys = list_existing_keys(get_s3_client(), s3_bucket, s3_image_prefix)

    source_key = f"s3://{s3_bucket}/{s3_key}" if (s3_bucket and s3_key) else (str(input_path) if input_path else None)
    if s3_bucket and s3_key:
        stream = iter_s3_records(s3_bucket, s3_key, fmt=input_fmt)
    elif input_path and input_path.exists():
        stream = iter_local_records(input_path, fmt=input_fmt)
    else:
        raise FileNotFoundError("Provide an existing --input file or --s3-bucket + --s3-key.")

    stats: dict[str, Any] = {
        "normalized": 0,
        "unchanged": 0,
        "submitted": 0,
        "quarantined": 0,
        "dlt_normalized_rows": 0,
        "dlt_quarantine_rows": 0,
        "inserted": None,
        "updated": None,
        "postgres_rows_written": None,
        "postgres_total_rows": None,
        "loads_ids": [],
        "errors": 0,
        "with_image": 0,
        "with_verified_image": 0,
        "with_mrp": 0,
        "dataset": dataset_name,
    }

    pipeline_kwargs: dict[str, Any] = {
        "pipeline_name": "tata_1mg_silver",
        "destination": destination,
        "dataset_name": dataset_name,
    }
    if pipelines_dir:
        pipeline_kwargs["pipelines_dir"] = pipelines_dir

    # Extract medicines completely to EOF before quarantine_medicines reads errors_path
    os.environ["EXTRACT__NEXT_ITEM_MODE"] = "fifo"

    pipeline = dlt.pipeline(**pipeline_kwargs)
    pipeline.drop_pending_packages()
    meds_res, quarantine_res = make_silver_resources(
        stream,
        errors_path=errors_path,
        stats=stats,
        s3_image_prefix=s3_image_prefix,
        verified_image_keys=verified_image_keys,
        dsn=dsn if destination == "postgres" else None,
        dataset_name=dataset_name,
        hash_chunk_size=hash_chunk_size,
        source_key=source_key,
        public_base_url=public_base_url,
    )
    load_info = pipeline.run([meds_res, quarantine_res])
    load_info.raise_on_failed_jobs()

    loads_ids = list(getattr(load_info, "loads_ids", []) or [])
    stats["loads_ids"] = loads_ids

    last_trace = getattr(pipeline, "last_trace", None)
    norm_info = getattr(last_trace, "last_normalize_info", None)
    row_counts = getattr(norm_info, "row_counts", None)
    if isinstance(row_counts, dict):
        stats["dlt_normalized_rows"] = int(row_counts.get("medicines", 0))
        stats["dlt_quarantine_rows"] = int(row_counts.get("quarantine_medicines", 0))

    if dsn and destination == "postgres" and before_count is not None:
        stats.update(_get_postgres_merge_counts(dsn, dataset_name, loads_ids, before_count))

    if stats.get("quarantined", 0) > 0 or stats.get("errors", 0) > 0:
        logger.warning(
            "Quarantined %d failed records in schema '%s' (validation errors=%d)",
            stats.get("quarantined", 0),
            dataset_name,
            stats.get("errors", 0),
        )
    logger.info("dlt load complete -> schema '%s': %s", dataset_name, stats)
    return stats


def main() -> None:
    """CLI entry point for the Silver dlt -> PostgreSQL load."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Stream normalized Tata 1mg data into PostgreSQL (pharma_db.pharma) via dlt.")
    parser.add_argument("--s3-bucket", default=os.getenv("R2_BUCKET_NAME") or os.getenv("S3_BUCKET_NAME"))
    parser.add_argument("--s3-key", default=None, help="R2/S3 key to stream (e.g. tata-1mg/1mg_data.json).")
    parser.add_argument("--input", type=Path, default=Path("output/1mg_data.json"))
    parser.add_argument("--input-format", choices=("auto", "json", "jsonl"), default="auto")
    parser.add_argument("--s3-image-prefix", default="tata-1mg/images")
    parser.add_argument("--errors", type=Path, default=Path("output/normalize_errors.jsonl"))
    parser.add_argument("--dataset", default="pharma", help="Target PostgreSQL schema name.")
    parser.add_argument("--pg-dsn", default=None, help="Optional PostgreSQL connection URI (pharma_db).")
    parser.add_argument("--hash-chunk-size", type=int, default=2000, help="Bounded chunk size for content_hash DB lookup.")
    args = parser.parse_args()

    run_dlt_silver(
        s3_bucket=args.s3_bucket,
        s3_key=args.s3_key,
        input_path=args.input,
        s3_image_prefix=args.s3_image_prefix,
        errors_path=args.errors,
        dataset_name=args.dataset,
        pg_dsn=args.pg_dsn,
        input_fmt=args.input_format,
        hash_chunk_size=args.hash_chunk_size,
    )


if __name__ == "__main__":
    main()
