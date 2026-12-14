"""Silver-stage dlt loader: schema evolution, explicit Postgres types, chunked dedup, quarantine."""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import re
import shutil
import tempfile
import uuid
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

import dlt
import psycopg
from botocore.exceptions import ClientError
from dotenv import load_dotenv
from psycopg import sql
from pydantic import ValidationError

from bronze.r2_upload import get_s3_client, list_existing_keys
from silver.normalize import (
    JSONStreamError,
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
    "data_type": "freeze",
}
_SAFE_SLUG_RE = re.compile(r"[^A-Za-z0-9_.-]+")


class SilverLockError(RuntimeError):
    """Raised when another Silver loader holds the advisory writer lock."""


class SilverQualityGateError(RuntimeError):
    """Raised when input has no records or validation error rate exceeds max_error_rate."""


class SilverReconciliationError(RuntimeError):
    """Raised when Postgres/dlt row counts do not match submitted counts."""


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
    "overdose_information": {"data_type": "text"},
    "country_of_origin": {"data_type": "text"},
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


def _source_slug(source_key: str | None) -> str:
    """Derive a collision-resistant filesystem-safe identifier from a source path or S3 URI."""
    if not source_key:
        return "default"
    stem = _SAFE_SLUG_RE.sub("_", Path(source_key.rstrip("/")).stem or "source").strip("_") or "source"
    digest = hashlib.sha1(source_key.encode("utf-8")).hexdigest()[:8]
    return f"{stem}_{digest}"


def _registry_path(pipelines_dir: str | Path) -> Path:
    return Path(pipelines_dir) / ".silver_pending_packages.json"


def _load_pending_registry(pipelines_dir: str | Path) -> dict[str, Any]:
    path = _registry_path(pipelines_dir)
    if not path.exists():
        return {"active": None, "deferred": {}}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            data.setdefault("active", None)
            data.setdefault("deferred", {})
            return data
    except (OSError, json.JSONDecodeError):
        pass
    return {"active": None, "deferred": {}}


def _save_pending_registry(pipelines_dir: str | Path, data: dict[str, Any]) -> None:
    path = _registry_path(pipelines_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2, sort_keys=True), encoding="utf-8")
    tmp.replace(path)


def _is_real_pipeline(pipeline: Any) -> bool:
    return isinstance(getattr(pipeline, "working_dir", None), (str, Path)) and isinstance(
        getattr(pipeline, "pipelines_dir", None), (str, Path)
    )


def _pending_load_ids(pipeline: Any) -> list[str]:
    list_ext = getattr(pipeline, "list_extracted_load_packages", None)
    list_norm = getattr(pipeline, "list_normalized_load_packages", None)
    ext_pkgs = list(list_ext()) if callable(list_ext) else []
    norm_pkgs = list(list_norm()) if callable(list_norm) else []
    return sorted({str(p) for p in (*ext_pkgs, *norm_pkgs)})


def _stash_pending_package_dirs(pipeline: Any, pipelines_dir: str | Path, entry: dict[str, Any], load_ids: list[str]) -> list[str]:
    """Copy pending extracted/normalized dlt package dirs into a per-source recovery directory."""
    if not _is_real_pipeline(pipeline) or not load_ids:
        return []
    working_dir = Path(pipeline.working_dir)
    slug = _source_slug(entry.get("source_key"))
    recovery_root = Path(pipelines_dir) / ".silver_recovery" / slug
    stashed_dirs: list[str] = []
    for lid in load_ids:
        for stage_rel in (Path("load") / "normalized" / lid, Path("load") / "new_packages" / lid, Path("normalize") / "extracted" / lid):
            src_dir = working_dir / stage_rel
            if src_dir.exists():
                dst_dir = recovery_root / lid / stage_rel
                dst_dir.parent.mkdir(parents=True, exist_ok=True)
                if dst_dir.exists():
                    shutil.rmtree(dst_dir, ignore_errors=True)
                shutil.copytree(src_dir, dst_dir)
                stashed_dirs.append(str(recovery_root / lid))
    return sorted(set(stashed_dirs))


def _remove_stashed_dirs(entry: dict[str, Any]) -> None:
    for raw_dir in entry.get("stashed_dirs", []) or []:
        p = Path(raw_dir)
        if p.exists():
            shutil.rmtree(p, ignore_errors=True)
        if p.parent.exists() and not any(p.parent.iterdir()):
            p.parent.rmdir()


def list_pending_sources(
    pipelines_dir: str | Path,
    pipeline_name: str = "tata_1mg_silver",
) -> list[dict[str, Any]]:
    """Return pending or deferred sources associated with their originating partition/file."""
    pdir = Path(pipelines_dir)
    reg = _load_pending_registry(pdir)
    out: list[dict[str, Any]] = []
    active = reg.get("active")
    if isinstance(active, dict) and active.get("source_key"):
        pending_ids: list[str] = []
        try:
            pl = dlt.attach(pipeline_name=pipeline_name, pipelines_dir=str(pdir))
            pending_ids = _pending_load_ids(pl)
        except Exception:
            pending_ids = list(active.get("load_ids") or [])
        if pending_ids or active.get("status") == "failed":
            item = dict(active)
            item["load_ids"] = pending_ids or list(active.get("load_ids") or [])
            item.setdefault("status", "pending")
            out.append(item)
    for src_key in sorted(reg.get("deferred", {})):
        item = dict(reg["deferred"][src_key])
        item.setdefault("status", "deferred")
        out.append(item)
    return out


def abort_pending_source(
    pipelines_dir: str | Path,
    *,
    source_key: str | None = None,
    abort_all: bool = False,
    pipeline_name: str = "tata_1mg_silver",
) -> int:
    """Deliberately discard pending/deferred state for a specific source_key (or explicit abort_all=True)."""
    if not source_key and not abort_all:
        raise ValueError("Specify source_key or set abort_all=True to deliberately abort pending packages.")
    pdir = Path(pipelines_dir)
    reg = _load_pending_registry(pdir)
    aborted = 0

    active = reg.get("active")
    if isinstance(active, dict) and (abort_all or active.get("source_key") == source_key):
        try:
            pl = dlt.attach(pipeline_name=pipeline_name, pipelines_dir=str(pdir))
            if _pending_load_ids(pl):
                _abort_pending_packages(pl)
        except Exception:
            pass
        reg["active"] = None
        aborted += 1

    deferred = dict(reg.get("deferred") or {})
    targets = list(deferred.keys()) if abort_all else ([source_key] if source_key in deferred else [])
    for key in targets:
        _remove_stashed_dirs(deferred[key])
        deferred.pop(key, None)
        aborted += 1
    reg["deferred"] = deferred
    _save_pending_registry(pdir, reg)
    return aborted


def recover_pending_source(
    pipelines_dir: str | Path,
    *,
    source_key: str | None = None,
    pg_dsn: str | None = None,
    destination: Any = "postgres",
    max_error_rate: float | None = 0.05,
    hash_chunk_size: int = 2000,
    loader_file_format: str | None = None,
    s3_client: Any = None,
) -> list[dict[str, Any]]:
    """Deliberately recover and reprocess pending or deferred sources from their originating partition."""
    pdir = Path(pipelines_dir)
    pending = list_pending_sources(pdir)
    if source_key is not None:
        pending = [item for item in pending if item.get("source_key") == source_key]
    results: list[dict[str, Any]] = []
    for entry in pending:
        input_path = Path(entry["input_path"]) if entry.get("input_path") else None
        stats = run_dlt_silver(
            s3_bucket=entry.get("s3_bucket"),
            s3_key=entry.get("s3_key"),
            input_path=input_path,
            s3_image_prefix=entry.get("s3_image_prefix"),
            errors_path=Path(entry["errors_path"]) if entry.get("errors_path") else None,
            dataset_name=entry.get("dataset_name", "pharma"),
            pg_dsn=pg_dsn,
            input_fmt=entry.get("input_fmt", "auto"),
            hash_chunk_size=hash_chunk_size,
            destination=destination,
            pipelines_dir=str(pdir),
            public_base_url=entry.get("public_base_url"),
            max_error_rate=max_error_rate,
            loader_file_format=loader_file_format,
            s3_client=s3_client,
        )
        results.append(stats)
    return results


class _SilverDb:
    """Manages session advisory locking and quarantine cleanup for a Silver Postgres schema."""

    def __init__(self, dsn: str, dataset_name: str) -> None:
        self.dsn = dsn
        self.dataset_name = dataset_name
        digest = hashlib.blake2b(f"tata_1mg_silver:{dataset_name}".encode("utf-8"), digest_size=8).digest()
        self._lock_key = int.from_bytes(digest, "big", signed=True)
        self._conn: psycopg.Connection | None = None
        self._locked = False

    def __enter__(self) -> "_SilverDb":
        self._ensure_conn()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def _ensure_conn(self) -> psycopg.Connection:
        if self._conn is None or self._conn.closed:
            self._conn = psycopg.connect(self.dsn, autocommit=True)
        return self._conn

    def acquire_writer_lock(self) -> None:
        conn = self._ensure_conn()
        with conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(%s::bigint)", (self._lock_key,))
            acquired = bool(cur.fetchone()[0])
        if not acquired:
            raise SilverLockError(
                f"Another Silver loader already holds the advisory writer lock for schema '{self.dataset_name}'."
            )
        self._locked = True

    def release_writer_lock(self) -> None:
        if self._locked and self._conn is not None and not self._conn.closed:
            try:
                with self._conn.cursor() as cur:
                    cur.execute("SELECT pg_advisory_unlock(%s::bigint)", (self._lock_key,))
            finally:
                self._locked = False

    def prune_stale_quarantine(
        self,
        *,
        source_key: str | None,
        current_quarantine_ids: list[str],
    ) -> int:
        """Delete stale quarantine rows for source_key not present in current_quarantine_ids."""
        if not source_key:
            return 0
        if not _table_has_column(self.dsn, self.dataset_name, "quarantine_medicines", "source_key"):
            return 0
        conn = self._ensure_conn()
        with conn.cursor() as cur:
            if current_quarantine_ids:
                cur.execute(
                    sql.SQL(
                        "DELETE FROM {}.quarantine_medicines "
                        "WHERE source_key = %s AND NOT (quarantine_id = ANY(%s))"
                    ).format(sql.Identifier(self.dataset_name)),
                    (source_key, current_quarantine_ids),
                )
            else:
                cur.execute(
                    sql.SQL("DELETE FROM {}.quarantine_medicines WHERE source_key = %s").format(
                        sql.Identifier(self.dataset_name)
                    ),
                    (source_key,),
                )
            return int(cur.rowcount or 0)

    def close(self) -> None:
        try:
            self.release_writer_lock()
        finally:
            if self._conn is not None and not self._conn.closed:
                self._conn.close()
            self._conn = None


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


def _abort_pending_packages(pipeline: Any) -> None:
    """Safely abort pending dlt packages (using abort_packages when supported)."""
    abort_fn = getattr(pipeline, "abort_packages", None)
    if callable(abort_fn):
        abort_fn()
        return
    drop_fn = getattr(pipeline, "drop_pending_packages", None)
    if callable(drop_fn):
        drop_fn()


def _has_pending_packages(pipeline: Any) -> bool:
    """Check whether pipeline has pending extracted/normalized packages without tripping mocks."""
    return bool(_pending_load_ids(pipeline))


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
    max_error_rate: float | None = 0.05,
    quarantine_ids_out: list[str] | None = None,
    quarantine_staging_path: Path | None = None,
) -> tuple[Any, Any]:
    """Build bounded-memory medicines + quarantine_medicines dlt resources.

    Appends error entries to `errors_path` without truncating prior logs while writing
    current-run quarantine rows to `quarantine_staging_path` so `quarantine_medicines`
    only yields rows from the current run.
    """
    if hash_chunk_size < 1:
        raise ValueError("hash_chunk_size must be >= 1")

    own_stage_file = False
    if quarantine_staging_path is None:
        errors_path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix="quarantine_stage_", suffix=".jsonl", dir=str(errors_path.parent))
        os.close(fd)
        quarantine_staging_path = Path(tmp_name)
        own_stage_file = True

    def _record_quarantine(
        raw: dict[str, Any],
        record_idx: int,
        errors: list[dict[str, Any]],
        err_f: Any,
        stage_f: Any,
    ) -> None:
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
        if quarantine_ids_out is not None:
            quarantine_ids_out.append(q_id)
        q_row = {
            "quarantine_id": q_id,
            "medicine_id": str(raw.get("medicine_id")) if raw.get("medicine_id") is not None else None,
            "source_url": str(raw.get("source_url")) if raw.get("source_url") is not None else None,
            "source_key": source_key,
            "record_index": record_idx,
            "raw_payload": raw,
            "validation_errors": errors,
            "failed_at": datetime.now(timezone.utc).isoformat(),
        }
        line = json.dumps(q_row, ensure_ascii=False, default=str) + "\n"
        err_f.write(line)
        err_f.flush()
        stage_f.write(line)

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
        seen_hashes: dict[str, str] = {}
        with (
            errors_path.open("a", encoding="utf-8") as err_f,
            quarantine_staging_path.open("w", encoding="utf-8") as stage_f,
        ):
            for record_idx, raw in enumerate(stream):
                try:
                    norm = normalize_record(
                        raw,
                        s3_image_prefix=s3_image_prefix,
                        verified_image_keys=verified_image_keys,
                        public_base_url=public_base_url,
                    )
                except ValidationError as exc:
                    _record_quarantine(raw, record_idx, exc.errors(), err_f, stage_f)
                    continue

                med_id = norm["medicine_id"]
                chash = str(norm.get("content_hash") or "")
                prev_hash = seen_hashes.get(med_id)
                if prev_hash is not None:
                    if prev_hash == chash:
                        stats["duplicates"] += 1
                        continue
                    stats["conflicting_duplicates"] += 1
                    _record_quarantine(
                        raw,
                        record_idx,
                        [
                            {
                                "type": "duplicate_medicine_id",
                                "loc": ("medicine_id",),
                                "msg": f"Conflicting duplicate medicine_id {med_id!r} (first-wins)",
                                "input": med_id,
                            }
                        ],
                        err_f,
                        stage_f,
                    )
                    continue

                seen_hashes[med_id] = chash
                stats["normalized"] += 1
                if norm.get("product_image_url"):
                    stats["with_image"] += 1
                if norm.get("image_s3_key"):
                    stats["with_verified_image"] += 1
                if norm.get("mrp") is not None:
                    stats["with_mrp"] += 1

                chunk_map[med_id] = norm
                if len(chunk_map) >= hash_chunk_size:
                    yield from _flush_chunk(chunk_map)
                    chunk_map.clear()

        total_seen = stats["normalized"] + stats["duplicates"] + stats["errors"]
        if total_seen == 0:
            raise SilverQualityGateError(f"Source '{source_key or '<stream>'}' contained no records.")
        if max_error_rate is not None:
            denom = stats["normalized"] + stats["errors"]
            err_rate = (stats["errors"] / denom) if denom > 0 else 1.0
            if err_rate > max_error_rate:
                raise SilverQualityGateError(
                    f"Silver quality gate tripped: {stats['errors']}/{denom} invalid records "
                    f"({err_rate:.1%} > {max_error_rate:.1%})."
                )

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
        try:
            if not quarantine_staging_path.exists():
                return
            with quarantine_staging_path.open("r", encoding="utf-8") as stage_f:
                for line in stage_f:
                    stripped = line.strip()
                    if stripped:
                        yield json.loads(stripped)
        finally:
            if own_stage_file and quarantine_staging_path.exists():
                quarantine_staging_path.unlink(missing_ok=True)

    return tata_1mg_medicines(), quarantine_medicines()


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
    max_error_rate: float | None = 0.05,
    loader_file_format: str | None = None,
    s3_client: Any = None,
) -> dict[str, Any]:
    """Stream normalized records through dlt with chunked content-hash dedup and quarantine."""
    dsn = configure_dlt_postgres_env(pg_dsn) if destination == "postgres" else pg_dsn

    source_etag: str | None = None
    verified_image_keys: set[str] | None = None
    if s3_bucket and s3_key:
        client = s3_client if s3_client is not None else get_s3_client()
        head = client.head_object(Bucket=s3_bucket, Key=s3_key)
        raw_etag = str(head.get("ETag") or "").strip('"')
        source_etag = raw_etag or None
        if s3_image_prefix:
            verified_image_keys = list_existing_keys(client, s3_bucket, s3_image_prefix)
        source_key: str | None = f"s3://{s3_bucket}/{s3_key}"
        stream = iter_s3_records(s3_bucket, s3_key, fmt=input_fmt, s3_client=client)
    elif input_path and input_path.exists():
        if s3_bucket and s3_image_prefix:
            client = s3_client if s3_client is not None else get_s3_client()
            verified_image_keys = list_existing_keys(client, s3_bucket, s3_image_prefix)
        source_key = str(input_path)
        stream = iter_local_records(input_path, fmt=input_fmt)
    else:
        raise FileNotFoundError("Provide an existing --input file or --s3-bucket + --s3-key.")

    slug = _source_slug(source_key)
    resolved_errors_path = errors_path if errors_path is not None else Path(f"output/normalize_errors_{slug}.jsonl")
    resolved_errors_path.parent.mkdir(parents=True, exist_ok=True)
    resolved_pipelines_dir = pipelines_dir or str(Path("output/.dlt_pipelines") / slug)

    stats: dict[str, Any] = {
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

        pipeline_kwargs: dict[str, Any] = {
            "pipeline_name": "tata_1mg_silver",
            "destination": destination,
            "dataset_name": dataset_name,
            "pipelines_dir": resolved_pipelines_dir,
        }

        # Extract medicines completely to EOF before quarantine_medicines reads quarantine_staging_path
        os.environ["EXTRACT__NEXT_ITEM_MODE"] = "fifo"

        pipeline = dlt.pipeline(**pipeline_kwargs)
        real_pipeline = _is_real_pipeline(pipeline)
        pending_ids = _pending_load_ids(pipeline)

        if real_pipeline:
            reg = _load_pending_registry(resolved_pipelines_dir)
            if pending_ids:
                active_entry = reg.get("active")
                owner_key = active_entry.get("source_key") if isinstance(active_entry, dict) else None
                if owner_key and owner_key != source_key:
                    stashed_dirs = _stash_pending_package_dirs(pipeline, resolved_pipelines_dir, active_entry, pending_ids)
                    deferred_entry = dict(active_entry)
                    deferred_entry.update(
                        {
                            "load_ids": pending_ids,
                            "stashed_dirs": stashed_dirs,
                            "deferred_at": datetime.now(timezone.utc).isoformat(),
                            "deferred_by": source_key,
                            "status": "deferred",
                        }
                    )
                    reg.setdefault("deferred", {})[owner_key] = deferred_entry
                    stats["deferred_pending_sources"].append(owner_key)
                    logger.warning(
                        "Preserved pending dlt packages %s from originating source '%s' into recovery store before running '%s'.",
                        pending_ids,
                        owner_key,
                        source_key,
                    )
                else:
                    logger.warning(
                        "Aborting pending dlt packages %s for originating source '%s' before retry.",
                        pending_ids,
                        owner_key or source_key,
                    )
                _abort_pending_packages(pipeline)
                reg["active"] = None
                _save_pending_registry(resolved_pipelines_dir, reg)

            reg["active"] = {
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
                "started_at": datetime.now(timezone.utc).isoformat(),
                "status": "pending",
            }
            _save_pending_registry(resolved_pipelines_dir, reg)
        elif pending_ids:
            logger.warning("Aborting pending dlt packages from a previous failed run before loading %s", source_key)
            _abort_pending_packages(pipeline)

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
        )

        run_kwargs: dict[str, Any] = {}
        if loader_file_format is not None:
            run_kwargs["loader_file_format"] = loader_file_format

        try:
            load_info = pipeline.run([meds_res, quarantine_res], **run_kwargs)
        except Exception as exc:
            root = _find_unwrapped_cause(exc)
            if root is not None:
                _abort_pending_packages(pipeline)
                if real_pipeline:
                    reg = _load_pending_registry(resolved_pipelines_dir)
                    reg["active"] = None
                    _save_pending_registry(resolved_pipelines_dir, reg)
                raise root from exc
            if real_pipeline:
                reg = _load_pending_registry(resolved_pipelines_dir)
                if isinstance(reg.get("active"), dict):
                    reg["active"]["load_ids"] = _pending_load_ids(pipeline)
                    reg["active"]["status"] = "failed"
                    reg["active"]["error"] = str(exc)
                    _save_pending_registry(resolved_pipelines_dir, reg)
            raise

        load_info.raise_on_failed_jobs()

        if real_pipeline:
            reg = _load_pending_registry(resolved_pipelines_dir)
            if isinstance(reg.get("active"), dict) and reg["active"].get("source_key") == source_key:
                reg["active"] = None
            deferred = reg.get("deferred") or {}
            if source_key in deferred:
                _remove_stashed_dirs(deferred.pop(source_key))
            reg["deferred"] = deferred
            _save_pending_registry(resolved_pipelines_dir, reg)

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
                f"but submitted medicines={stats['submitted']} quarantine={stats['quarantined']}."
            )

        if db is not None and dsn is not None and before_count is not None:
            stats.update(_get_postgres_merge_counts(dsn, dataset_name, loads_ids, before_count))
            if stats["postgres_rows_written"] is not None and stats["postgres_rows_written"] != stats["submitted"]:
                raise SilverReconciliationError(
                    f"Postgres wrote {stats['postgres_rows_written']} rows to {dataset_name}.medicines, "
                    f"expected {stats['submitted']}."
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
        pipelines_dir=args.pipelines_dir,
        max_error_rate=None if args.no_quality_gate else args.max_error_rate,
        loader_file_format=args.loader_file_format,
    )


if __name__ == "__main__":
    main()
