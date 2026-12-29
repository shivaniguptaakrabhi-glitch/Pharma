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

    if suffix == ".jsonl":
        with p.open("r", encoding="utf-8") as f:
            for line in f:
                s = line.strip()
                if s:
                    obj = json.loads(s)
                    if isinstance(obj, dict):
                        yield obj
        return

    if suffix == ".json":
        with p.open("r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, list):
            for obj in data:
                if isinstance(obj, dict):
                    yield obj
            return
        if isinstance(data, dict) and isinstance(data.get("items"), list):
            for obj in data["items"]:
                if isinstance(obj, dict):
                    yield obj
            return
        raise ValueError("JSON hospital file must contain a list of objects or {'items': [...]}.")

    raise ValueError(f"Unsupported hospital file format {suffix!r}; expected CSV, JSON, or JSONL.")
