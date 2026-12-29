"""Bronze-stage ingestion for tenant-scoped hospital formulary CSV/JSON files."""

from __future__ import annotations

import csv
import hashlib
import json
from pathlib import Path
from typing import Any, Iterator

_SUPPORTED_SUFFIXES = {".csv", ".json", ".jsonl"}


def compute_file_sha256(path: str | Path) -> str:
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def upload_hospital_raw_to_r2(
    file_path: str | Path,
    *,
    tenant_code: str,
    bucket: str,
    s3_client: Any,
    prefix: str = "hospital/raw",
) -> dict[str, str]:
    """Upload an immutable hospital formulary file to R2 under `<prefix>/<tenant_code>/`."""
    p = Path(file_path)
    if not p.is_file():
        raise FileNotFoundError(f"Hospital formulary file not found: {p}")
    if p.suffix.lower() not in _SUPPORTED_SUFFIXES:
        raise ValueError(f"Unsupported hospital file format {p.suffix!r}; expected CSV, JSON, or JSONL.")

    clean_tenant = tenant_code.strip().lower()
    if not clean_tenant:
        raise ValueError("tenant_code is required for Bronze hospital upload.")

    checksum = compute_file_sha256(p)
    key = f"{prefix.strip('/')}/{clean_tenant}/{checksum[:12]}_{p.name}"
    s3_client.upload_file(
        str(p),
        bucket,
        key,
        ExtraArgs={"Metadata": {"tenant_code": clean_tenant, "sha256": checksum}},
    )
    return {"bucket": bucket, "key": key, "uri": f"s3://{bucket}/{key}", "sha256": checksum}


def download_hospital_raw_from_r2(
    r2_key: str,
    dest_path: str | Path,
    *,
    bucket: str,
    s3_client: Any,
) -> Path:
    """Download an immutable hospital formulary snapshot from R2 to `dest_path`."""
    target = Path(dest_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    s3_client.download_file(bucket, r2_key, str(target))
    return target


def find_latest_hospital_r2_key(
    tenant_code: str,
    *,
    bucket: str,
    s3_client: Any,
    prefix: str = "hospital/raw",
) -> str:
    """Return the newest R2 object key under `<prefix>/<tenant_code>/`."""
    clean_tenant = tenant_code.strip().lower()
    if not clean_tenant:
        raise ValueError("tenant_code is required.")
    search_prefix = f"{prefix.strip('/')}/{clean_tenant}/"
    latest_key = ""
    latest_mod = None
    for page in s3_client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=search_prefix):
        for obj in page.get("Contents") or []:
            key = obj.get("Key") or ""
            mod = obj.get("LastModified")
            if key and (latest_mod is None or (mod is not None and mod > latest_mod)):
                latest_mod = mod
                latest_key = key
    if not latest_key:
        raise FileNotFoundError(f"No hospital raw files found in s3://{bucket}/{search_prefix}")
    return latest_key


def iter_hospital_raw_records(file_path: str | Path) -> Iterator[dict[str, Any]]:
    """Stream raw hospital formulary rows from CSV, JSON array, or JSONL without mutating values."""
    p = Path(file_path)
    if not p.is_file():
        raise FileNotFoundError(f"Hospital formulary file not found: {p}")

    suffix = p.suffix.lower()
    if suffix == ".csv":
        with p.open("r", encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                yield dict(row)
        return

    if suffix in {".json", ".jsonl"}:
        with p.open("r", encoding="utf-8-sig") as f:
            first_char = ""
            while True:
                ch = f.read(1)
                if not ch:
                    return
                if not ch.isspace():
                    first_char = ch
                    break
            f.seek(0)

            if first_char == "[":
                data = json.load(f)
                if not isinstance(data, list):
                    raise ValueError("JSON hospital file starting with '[' must contain a list of objects.")
                for obj in data:
                    if isinstance(obj, dict):
                        yield obj
                return

            # Starts with '{': could be JSONL (one JSON object per line) or a pretty/single {'items': [...]} object
            yielded_any = False
            for line_no, line in enumerate(f, 1):
                s = line.strip()
                if not s:
                    continue
                try:
                    obj = json.loads(s)
                except json.JSONDecodeError:
                    if line_no == 1 or not yielded_any:
                        f.seek(0)
                        data = json.load(f)
                        if isinstance(data, dict) and isinstance(data.get("items"), list):
                            for item in data["items"]:
                                if isinstance(item, dict):
                                    yield item
                            return
                    raise
                if isinstance(obj, dict) and isinstance(obj.get("items"), list) and line_no == 1:
                    rest = f.read().strip()
                    if not rest:
                        for item in obj["items"]:
                            if isinstance(item, dict):
                                yield item
                        return
                if isinstance(obj, dict):
                    yielded_any = True
                    yield obj
            return

    raise ValueError(f"Unsupported hospital file format {suffix!r}; expected CSV, JSON, or JSONL.")
