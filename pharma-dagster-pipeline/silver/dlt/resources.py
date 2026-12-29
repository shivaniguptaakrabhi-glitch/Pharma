"""DLT resource builders for medicines and quarantine_medicines with dedup, quality gate, and append-only logs."""

from __future__ import annotations

import json
import os
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator

import dlt
from pydantic import ValidationError

from silver.normalization.normalize import (
    build_image_storage_url,
    compute_content_hash,
    normalize_record,
)
from silver.dlt.pg_ops import fetch_chunk_hashes, fetch_chunk_image_state
from silver.dlt.schema_hints import (
    DEFAULT_MAX_ERROR_RATE,
    EXPLICIT_COLUMNS,
    NESTED_HINTS,
    QUARANTINE_COLUMNS,
    SILVER_SCHEMA_CONTRACT,
    SilverQualityGateError,
)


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
    max_error_rate: float | None = DEFAULT_MAX_ERROR_RATE,
    quarantine_ids_out: list[str] | None = None,
    quarantine_staging_path: Path | None = None,
    fetch_hashes_fn: Callable[[str, str, list[str]], dict[str, str]] | None = None,
    fetch_image_state_fn: Callable[[str, str, list[str]], dict[str, tuple[str | None, str | None]]] | None = None,
) -> tuple[Any, Any]:
    """Build bounded-memory medicines + quarantine_medicines dlt resources.

    Appends error entries to `errors_path` without truncating prior logs while writing
    current-run quarantine rows to `quarantine_staging_path` so `quarantine_medicines`
    only yields rows from the current run.
    """
    if hash_chunk_size < 1:
        raise ValueError("hash_chunk_size must be >= 1")

    hashes_fn = fetch_hashes_fn or fetch_chunk_hashes
    images_fn = fetch_image_state_fn or fetch_chunk_image_state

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
        existing = hashes_fn(dsn, dataset_name, med_ids) if dsn else {}
        preserved_imgs = (
            images_fn(dsn, dataset_name, med_ids)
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
                stats["records_read"] = stats.get("records_read", 0) + 1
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
            stats["error_rate"] = 1.0
            raise SilverQualityGateError(
                f"Source '{source_key or '<stream>'}' contained no records.",
                stats=stats,
            )
        denom = stats["normalized"] + stats["errors"]
        err_rate = (stats["errors"] / denom) if denom > 0 else 1.0
        stats["error_rate"] = round(err_rate, 6)
        if max_error_rate is not None and err_rate > max_error_rate:
            raise SilverQualityGateError(
                f"Silver quality gate tripped: {stats['errors']}/{denom} invalid records "
                f"({err_rate:.1%} > {max_error_rate:.1%}).",
                stats=stats,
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
