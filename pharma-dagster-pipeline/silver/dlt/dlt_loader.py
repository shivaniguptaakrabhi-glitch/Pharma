"""Silver-stage dlt loader orchestrator & CLI (re-exporting schema, pg_ops, recovery, and resources)."""

from __future__ import annotations

import argparse
import json
import logging
import os
import tempfile
from collections import deque
from pathlib import Path
from typing import Any

import dlt
import psycopg  # Kept at module level so unit tests can patch silver.dlt_loader.psycopg
from botocore.exceptions import ClientError
from dotenv import load_dotenv

from bronze.tata_1mg.r2_upload import get_s3_client, list_existing_keys
from silver.normalization.normalize import JSONStreamError, iter_local_records, iter_s3_records
from silver.dlt.pg_ops import (
    _SilverDb,
    _get_postgres_merge_counts,
    _get_postgres_row_count,
    _table_has_column,
    configure_dlt_postgres_env,
    fetch_chunk_hashes,
    fetch_chunk_image_state,
)
from silver.dlt.recovery import (
    _abort_pending_packages,
    _has_pending_packages,
    _source_slug,
    abort_pending_source,
    clear_active_pending,
    list_pending_sources,
    mark_pending_failure,
    mark_run_completed,
    prepare_pending_packages,
    recover_pending_source,
)
from silver.dlt.resources import make_silver_resources
from silver.dlt.schema_hints import (
    DEFAULT_MAX_ERROR_RATE,
    EXPLICIT_COLUMNS,
    NESTED_HINTS,
    QUARANTINE_COLUMNS,
    SILVER_SCHEMA_CONTRACT,
    SilverLoadError,
    SilverLockError,
    SilverQualityGateError,
    SilverReconciliationError,
)

load_dotenv()
logger = logging.getLogger(__name__)

__all__ = [
    "DEFAULT_MAX_ERROR_RATE",
    "SILVER_SCHEMA_CONTRACT",
    "EXPLICIT_COLUMNS",
    "NESTED_HINTS",
    "QUARANTINE_COLUMNS",
    "SilverLoadError",
    "SilverLockError",
    "SilverQualityGateError",
    "SilverReconciliationError",
    "_SilverDb",
    "_table_has_column",
    "_get_postgres_row_count",
    "fetch_chunk_hashes",
    "fetch_chunk_image_state",
    "_get_postgres_merge_counts",
    "configure_dlt_postgres_env",
    "list_pending_sources",
    "abort_pending_source",
    "recover_pending_source",
    "make_silver_resources",
    "run_dlt_silver",
    "main",
]


def _find_unwrapped_cause(exc: BaseException) -> BaseException | None:
    """Walk chained/wrapped dlt exceptions to recover root Silver/stream/S3 errors."""
    queue: deque[BaseException] = deque([exc])
    seen: set[int] = set()
    while queue:
        cur = queue.popleft()
        if id(cur) in seen:
            continue
        seen.add(id(cur))
        if isinstance(cur, (SilverQualityGateError, JSONStreamError, ClientError)):
            return cur
        for attr in ("exception", "__cause__", "__context__"):
            nxt = getattr(cur, attr, None)
            if isinstance(nxt, BaseException) and id(nxt) not in seen:
                queue.append(nxt)
    return None


def _open_input_source(
    *,
    s3_bucket: str | None,
    s3_key: str | None,
    input_path: Path | None,
    s3_image_prefix: str | None,
    input_fmt: str,
    s3_client: Any,
) -> tuple[Any, str, str | None, set[str] | None]:
    """Resolve S3/local input stream, canonical source_key, optional ETag, and verified image keys."""
    verified_image_keys: set[str] | None = None
    if s3_bucket and s3_key:
        client = s3_client if s3_client is not None else get_s3_client()
        head = client.head_object(Bucket=s3_bucket, Key=s3_key)
        raw_etag = str(head.get("ETag") or "").strip('"')
        source_etag = raw_etag or None
        if s3_image_prefix:
            verified_image_keys = list_existing_keys(client, s3_bucket, s3_image_prefix)
        source_key = f"s3://{s3_bucket}/{s3_key}"
        stream = iter_s3_records(s3_bucket, s3_key, fmt=input_fmt, s3_client=client)
        return stream, source_key, source_etag, verified_image_keys

    if input_path and input_path.exists():
        if s3_bucket and s3_image_prefix:
            client = s3_client if s3_client is not None else get_s3_client()
            verified_image_keys = list_existing_keys(client, s3_bucket, s3_image_prefix)
        source_key = str(input_path)
        stream = iter_local_records(input_path, fmt=input_fmt)
        return stream, source_key, None, verified_image_keys

    raise FileNotFoundError("Provide an existing --input file or --s3-bucket + --s3-key.")


def run_dlt_silver(
    s3_bucket: str | None = None,
    s3_key: str | None = None,
    input_path: Path | None = Path("output/1mg_data.json"),
    s3_image_prefix: str | None = "tata-1mg/images",
    errors_path: Path | None = None,
    dataset_name: str = "pharma",
    pg_dsn: str | None = None,
    input_fmt: str = "auto",
    hash_chunk_size: int = 2000,
    destination: Any = "postgres",
    pipelines_dir: str | None = None,
    public_base_url: str | None = None,
    max_error_rate: float | None = DEFAULT_MAX_ERROR_RATE,
    loader_file_format: str | None = None,
    s3_client: Any = None,
) -> dict[str, Any]:
    """Stream normalized records through dlt with chunked content-hash dedup and quarantine."""
    dsn = configure_dlt_postgres_env(pg_dsn) if destination == "postgres" else pg_dsn

    stream, source_key, source_etag, verified_image_keys = _open_input_source(
        s3_bucket=s3_bucket,
        s3_key=s3_key,
        input_path=input_path,
        s3_image_prefix=s3_image_prefix,
        input_fmt=input_fmt,
        s3_client=s3_client,
    )

    slug = _source_slug(source_key)
    resolved_errors_path = errors_path if errors_path is not None else Path(f"output/normalize_errors_{slug}.jsonl")
    resolved_errors_path.parent.mkdir(parents=True, exist_ok=True)
    resolved_pipelines_dir = pipelines_dir or str(Path("output/.dlt_pipelines") / slug)

    stats: dict[str, Any] = {
        "records_read": 0,
        "normalized": 0,
        "duplicates": 0,
        "conflicting_duplicates": 0,
        "unchanged": 0,
        "submitted": 0,
        "quarantined": 0,
        "quarantine_pruned": 0,
        "deferred_pending_sources": [],
        "dlt_normalized_rows": 0,
        "dlt_quarantine_rows": 0,
        "inserted": None,
        "updated": None,
        "postgres_rows_written": None,
        "postgres_total_rows": None,
        "loads_ids": [],
        "errors": 0,
        "error_rate": 0.0,
        "with_image": 0,
        "with_verified_image": 0,
        "with_mrp": 0,
        "dataset": dataset_name,
        "source_key": source_key,
        "source_etag": source_etag,
    }

    fd, stage_tmp = tempfile.mkstemp(
        prefix=f"quarantine_stage_{slug}_",
        suffix=".jsonl",
        dir=str(resolved_errors_path.parent),
    )
    os.close(fd)
    quarantine_staging_path = Path(stage_tmp)

    db: _SilverDb | None = _SilverDb(dsn, dataset_name) if (dsn and destination == "postgres") else None
    try:
        if db is not None:
            db.acquire_writer_lock()
            before_count: int | None = _get_postgres_row_count(dsn, dataset_name)
        else:
            before_count = None

        # Extract medicines completely to EOF before quarantine_medicines reads quarantine_staging_path
        os.environ["EXTRACT__NEXT_ITEM_MODE"] = "fifo"

        pipeline = dlt.pipeline(
            pipeline_name="tata_1mg_silver",
            destination=destination,
            dataset_name=dataset_name,
            pipelines_dir=resolved_pipelines_dir,
        )
        real_pipeline = prepare_pending_packages(
            pipeline,
            resolved_pipelines_dir,
            source_key,
            {
                "source_key": source_key,
                "s3_bucket": s3_bucket,
                "s3_key": s3_key,
                "input_path": str(input_path) if input_path is not None else None,
                "input_fmt": input_fmt,
                "s3_image_prefix": s3_image_prefix,
                "errors_path": str(resolved_errors_path),
                "dataset_name": dataset_name,
                "public_base_url": public_base_url,
                "pipelines_dir": resolved_pipelines_dir,
            },
            stats,
        )

        current_quarantine_ids: list[str] = []
        meds_res, quarantine_res = make_silver_resources(
            stream,
            errors_path=resolved_errors_path,
            stats=stats,
            s3_image_prefix=s3_image_prefix,
            verified_image_keys=verified_image_keys,
            dsn=dsn if destination == "postgres" else None,
            dataset_name=dataset_name,
            hash_chunk_size=hash_chunk_size,
            source_key=source_key,
            public_base_url=public_base_url,
            max_error_rate=max_error_rate,
            quarantine_ids_out=current_quarantine_ids,
            quarantine_staging_path=quarantine_staging_path,
            fetch_hashes_fn=fetch_chunk_hashes,
            fetch_image_state_fn=fetch_chunk_image_state,
        )

        run_kwargs: dict[str, Any] = {"loader_file_format": loader_file_format} if loader_file_format is not None else {}

        try:
            load_info = pipeline.run([meds_res, quarantine_res], **run_kwargs)
        except Exception as exc:
            root = _find_unwrapped_cause(exc)
            if root is not None:
                _abort_pending_packages(pipeline)
                if real_pipeline:
                    clear_active_pending(resolved_pipelines_dir)
                raise root from exc
            if real_pipeline:
                mark_pending_failure(resolved_pipelines_dir, pipeline, exc)
            raise

        load_info.raise_on_failed_jobs()

        if real_pipeline:
            mark_run_completed(resolved_pipelines_dir, source_key)

        loads_ids = list(getattr(load_info, "loads_ids", []) or [])
        stats["loads_ids"] = loads_ids

        last_trace = getattr(pipeline, "last_trace", None)
        norm_info = getattr(last_trace, "last_normalize_info", None)
        row_counts = getattr(norm_info, "row_counts", None)
        if isinstance(row_counts, dict):
            stats["dlt_normalized_rows"] = int(row_counts.get("medicines", 0))
            stats["dlt_quarantine_rows"] = int(row_counts.get("quarantine_medicines", 0))

        # Reconcile non-CSV normalize counts (CSV row_counts count newlines in multiline strings)
        if loader_file_format != "csv" and (
            stats["dlt_normalized_rows"] != stats["submitted"]
            or stats["dlt_quarantine_rows"] != stats["quarantined"]
        ):
            raise SilverReconciliationError(
                f"dlt normalized medicines={stats['dlt_normalized_rows']} quarantine={stats['dlt_quarantine_rows']}, "
                f"but submitted medicines={stats['submitted']} quarantine={stats['quarantined']}.",
                stats=stats,
            )

        if db is not None and dsn is not None and before_count is not None:
            stats.update(_get_postgres_merge_counts(dsn, dataset_name, loads_ids, before_count))
            if stats["postgres_rows_written"] is not None and stats["postgres_rows_written"] != stats["submitted"]:
                raise SilverReconciliationError(
                    f"Postgres wrote {stats['postgres_rows_written']} rows to {dataset_name}.medicines, "
                    f"expected {stats['submitted']}.",
                    stats=stats,
                )
            stats["quarantine_pruned"] = db.prune_stale_quarantine(
                source_key=source_key,
                current_quarantine_ids=current_quarantine_ids,
            )

        if stats.get("quarantined", 0) > 0 or stats.get("errors", 0) > 0:
            logger.warning(
                "Quarantined %d failed records in schema '%s' (validation errors=%d)",
                stats.get("quarantined", 0),
                dataset_name,
                stats.get("errors", 0),
            )
        logger.info("dlt load complete -> schema '%s': %s", dataset_name, stats)
        return stats
    finally:
        quarantine_staging_path.unlink(missing_ok=True)
        if db is not None:
            db.close()


def main() -> None:
    """CLI entry point for the Silver dlt -> PostgreSQL load."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Stream normalized Tata 1mg data into PostgreSQL (pharma_db.pharma) via dlt.")
    parser.add_argument("--s3-bucket", default=os.getenv("R2_BUCKET_NAME") or os.getenv("S3_BUCKET_NAME"))
    parser.add_argument("--s3-key", default=None, help="R2/S3 key to stream (e.g. tata-1mg/partitions/part_01.json).")
    parser.add_argument("--input", type=Path, default=Path("output/1mg_data.json"))
    parser.add_argument("--input-format", choices=("auto", "json", "jsonl"), default="auto")
    parser.add_argument("--s3-image-prefix", default="tata-1mg/images")
    parser.add_argument("--no-verify-images", action="store_true", help="Skip R2 image key lookup when loading from --input.")
    parser.add_argument("--errors", type=Path, default=None, help="Append-only error log path (defaults per source).")
    parser.add_argument("--pipelines-dir", default=None, help="dlt working directory (defaults per source).")
    parser.add_argument("--dataset", default="pharma", help="Target PostgreSQL schema name.")
    parser.add_argument("--pg-dsn", default=None, help="Optional PostgreSQL connection URI (pharma_db).")
    parser.add_argument("--hash-chunk-size", type=int, default=2000, help="Bounded chunk size for content_hash DB lookup.")
    parser.add_argument("--max-error-rate", type=float, default=0.05, help="Fail before loading if error rate exceeds this threshold.")
    parser.add_argument("--no-quality-gate", action="store_true", help="Disable the pre-load quality error-rate gate.")
    parser.add_argument("--loader-file-format", choices=("insert_values", "csv"), default=None)
    parser.add_argument("--list-pending", action="store_true", help="List pending/deferred sources in --pipelines-dir.")
    parser.add_argument("--recover-pending", action="store_true", help="Recover and reprocess pending/deferred sources.")
    parser.add_argument("--abort-pending-source", default=None, help="Deliberately abort pending package for this source_key.")
    args = parser.parse_args()

    if args.list_pending or args.recover_pending or args.abort_pending_source:
        pdir = args.pipelines_dir or "output/.dlt_pipelines"
        if args.list_pending:
            print(json.dumps(list_pending_sources(pdir), indent=2))
            return
        if args.abort_pending_source:
            removed = abort_pending_source(pdir, source_key=args.abort_pending_source)
            logger.info("Aborted %d pending entry/entries for source '%s'.", removed, args.abort_pending_source)
            return
        recover_pending_source(
            pdir,
            pg_dsn=args.pg_dsn,
            max_error_rate=None if args.no_quality_gate else args.max_error_rate,
            loader_file_format=args.loader_file_format,
        )
        return

    s3_bucket = args.s3_bucket
    s3_image_prefix = None if args.no_verify_images else args.s3_image_prefix
    if not args.s3_key and s3_bucket and (
        "your_r2_" in s3_bucket
        or "your_cloudflare_account_id" in (os.getenv("R2_ENDPOINT_URL") or os.getenv("R2_ACCOUNT_ID") or "")
    ):
        logger.info("Skipping R2 image verification for local --input run because R2 env vars use placeholders.")
        s3_bucket = None
        s3_image_prefix = None

    run_dlt_silver(
        s3_bucket=s3_bucket,
        s3_key=args.s3_key,
        input_path=args.input,
        s3_image_prefix=s3_image_prefix,
        errors_path=args.errors,
        dataset_name=args.dataset,
        pg_dsn=args.pg_dsn,
        input_fmt=args.input_format,
        hash_chunk_size=args.hash_chunk_size,
        pipelines_dir=args.pipelines_dir,
        max_error_rate=None if args.no_quality_gate else args.max_error_rate,
        loader_file_format=args.loader_file_format,
    )


if __name__ == "__main__":
    main()
