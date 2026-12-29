"""Upload ABDM/CDCI flat files to Cloudflare R2 (abdm/raw/) and/or PostgreSQL (abdm schema)."""

from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import hashlib
import json
import logging
import os
from pathlib import Path
import sys
from typing import Any
import uuid

import psycopg
from dotenv import load_dotenv

from bronze.tata_1mg.r2_upload import R2PipelineError, default_bucket, get_s3_client, upload_file_to_s3

load_dotenv()
logger = logging.getLogger(__name__)

ABDM_RAW_PREFIX = f"{(os.getenv('ABDM_R2_PREFIX') or 'abdm').strip('/')}/raw"
DEFAULT_ABDM_DIR = Path("CommonDrugCodesForIndia_FlatFilePackage")


def upload_abdm_raw_to_r2(
    data_dir: str | Path = DEFAULT_ABDM_DIR,
    *,
    bucket: str | None = None,
    raw_prefix: str = ABDM_RAW_PREFIX,
    run_id: str | None = None,
    s3_client=None,
) -> list[str]:
    """Upload ABDM *Master.txt files and schema.sql to immutable snapshot + latest keys in R2."""
    folder = Path(data_dir)
    if not folder.is_dir():
        raise R2PipelineError(f"ABDM folder not found: {folder.resolve()}")

    bucket = bucket or default_bucket()
    if not bucket:
        raise R2PipelineError("Missing bucket: set R2_BUCKET_NAME (or R2_API_ENDPOINT) in .env")

    files = sorted(folder.glob("*Master.txt"))
    schema_file = folder / "schema.sql"
    if schema_file.is_file():
        files.append(schema_file)
    if not files:
        raise R2PipelineError(f"No *Master.txt files found in {folder.resolve()}")

    now_utc = datetime.now(timezone.utc)
    snapshot_id = (run_id or "").strip() or f"{now_utc.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
    s3 = s3_client if s3_client is not None else get_s3_client()
    uploaded: list[str] = []
    manifest_files: list[dict[str, Any]] = []
    prefix = raw_prefix.rstrip("/")
    snapshot_prefix = f"{prefix}/snapshots/{snapshot_id}"
    for path in files:
        sha256 = hashlib.sha256(path.read_bytes()).hexdigest()
        snap_key = f"{snapshot_prefix}/{path.name}"
        latest_key = f"{prefix}/{path.name}"
        snap_uri = upload_file_to_s3(path, bucket, snap_key, s3_client=s3)
        upload_file_to_s3(path, bucket, latest_key, s3_client=s3)
        uploaded.append(snap_uri)
        manifest_files.append({"filename": path.name, "sha256": sha256, "bytes": path.stat().st_size, "snapshot_uri": snap_uri})

    manifest = {
        "run_id": snapshot_id,
        "uploaded_at": now_utc.isoformat(),
        "source": "abdm",
        "files": manifest_files,
    }
    manifest_key = f"{snapshot_prefix}/manifest.json"
    s3.put_object(
        Bucket=bucket,
        Key=manifest_key,
        Body=json.dumps(manifest, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    uploaded.append(f"s3://{bucket}/{manifest_key}")
    logger.info("Uploaded %d ABDM snapshot artifacts -> s3://%s/%s/", len(uploaded), bucket, snapshot_prefix)
    return uploaded


def download_abdm_raw_from_r2(
    dest_dir: str | Path,
    *,
    bucket: str | None = None,
    raw_prefix: str = ABDM_RAW_PREFIX,
    s3_client=None,
) -> Path:
    """Download ABDM *Master.txt files and schema.sql from R2 (`abdm/raw/`) into `dest_dir`."""
    target = Path(dest_dir)
    target.mkdir(parents=True, exist_ok=True)
    bucket = bucket or default_bucket()
    if not bucket:
        raise R2PipelineError("Missing bucket: set R2_BUCKET_NAME (or R2_API_ENDPOINT) in .env")

    s3 = s3_client if s3_client is not None else get_s3_client()
    prefix = f"{raw_prefix.rstrip('/')}/"
    downloaded = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents") or []:
            key = obj.get("Key") or ""
            fname = Path(key).name
            if fname.endswith("Master.txt") or fname == "schema.sql":
                s3.download_file(bucket, key, str(target / fname))
                downloaded += 1
    if downloaded == 0:
        raise R2PipelineError(f"No ABDM raw files found in s3://{bucket}/{prefix}")
    logger.info("Downloaded %d ABDM files from s3://%s/%s -> %s", downloaded, bucket, prefix, target)
    return target


def _iter_tsv_rows(folder: Path, name: str, ncols: int):
    path = folder / f"{name}.txt"
    with path.open(encoding="utf-8", newline="") as f:
        reader = csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE)
        next(reader)  # skip header
        for line_no, row in enumerate(reader, 2):
            row = [c.strip() for c in row]
            if not row or not row[0]:
                continue
            if len(row) > ncols and any(row[ncols:]):
                logger.warning("Skipping %s line %d: %d fields", name, line_no, len(row))
                continue
            yield (row + [""] * ncols)[:ncols]


def _parse_date(val: str) -> str | None:
    return f"{val[:4]}-{val[4:6]}-{val[6:8]}" if len(val) == 8 else None


def _none_if_empty(val: str) -> str | None:
    return val or None


def _copy_rows(cur: psycopg.Cursor, table: str, cols: list[str], rows) -> None:
    with cur.copy(f"COPY {table}({','.join(cols)}) FROM STDIN") as cp:
        for row in rows:
            cp.write_row(row)


def load_abdm_to_postgres(
    data_dir: str | Path = DEFAULT_ABDM_DIR,
    dsn: str | None = None,
    schema: str = "abdm",
    *,
    truncate_first: bool = False,
) -> None:
    """Create `abdm` schema/tables (if missing) and load the 7 *Master.txt files into PostgreSQL."""
    folder = Path(data_dir)
    dsn = dsn or os.getenv("DATABASE_URL")
    if not dsn:
        raise R2PipelineError("Missing DATABASE_URL in .env (or pass --dsn)")

    schema_sql = (folder / "schema.sql").read_text(encoding="utf-8")
    with psycopg.connect(dsn) as con, con.cursor() as cur:
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        cur.execute(f"SET search_path TO {schema}")
        cur.execute(
            "SELECT to_regclass(%s)", (f"{schema}.substance",)
        )
        if cur.fetchone()[0] is None:
            cur.execute(schema_sql)
        elif truncate_first:
            cur.execute(
                "TRUNCATE brand, generic_route, generic_substance, generic, "
                "product, supplier, dose_form, route_of_administration, substance CASCADE"
            )

        _copy_rows(
            cur,
            "substance",
            "id,name,cas_number,unii,description,molecular_weight,toxicity,smiles,inchi,iupac_name,molecular_formula,last_updated_on".split(","),
            ([_none_if_empty(c) for c in r[:11]] + [_parse_date(r[11])] for r in _iter_tsv_rows(folder, "SubstanceMaster", 12)),
        )
        _copy_rows(cur, "route_of_administration", ["id", "name"], _iter_tsv_rows(folder, "RouteOfAdministrationMaster", 2))
        _copy_rows(cur, "dose_form", ["id", "name"], _iter_tsv_rows(folder, "DrugFormMaster", 2))
        _copy_rows(
            cur,
            "supplier",
            ["id", "name", "country"],
            ([r[0], r[1], _none_if_empty(r[2])] for r in _iter_tsv_rows(folder, "SupplierMaster", 3)),
        )
        _copy_rows(cur, "product", ["id", "name"], _iter_tsv_rows(folder, "ProductMaster", 2))

        generics = list(_iter_tsv_rows(folder, "GenericMaster", 12))
        _copy_rows(
            cur,
            "generic",
            "id,name,dose_form_id,therapeutic_role,indication,contraindication,drug_interaction,classification,source,last_updated_on".split(","),
            ([r[0], r[1], _none_if_empty(r[4]), _none_if_empty(r[5]), _none_if_empty(r[6]), _none_if_empty(r[7]), _none_if_empty(r[8]), _none_if_empty(r[9]), _none_if_empty(r[10]), _parse_date(r[11])] for r in generics),
        )
        _copy_rows(cur, "generic_substance", ["generic_id", "substance_id"], {(r[0], s) for r in generics for s in r[2].split("+") if s})
        _copy_rows(cur, "generic_route", ["generic_id", "route_id"], {(r[0], s) for r in generics for s in r[3].split("+") if s})
        _copy_rows(
            cur,
            "brand",
            "id,name,product_id,supplier_id,generic_id,license_number,license_status,excipient,last_updated_on".split(","),
            ([r[0], r[1], _none_if_empty(r[2]), _none_if_empty(r[3]), _none_if_empty(r[4]), _none_if_empty(r[5]), _none_if_empty(r[6]), _none_if_empty(r[7]), _parse_date(r[8])] for r in _iter_tsv_rows(folder, "BrandMaster", 9)),
        )
    logger.info("Loaded ABDM tables into PostgreSQL schema '%s'", schema)


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", handlers=[logging.StreamHandler(sys.stdout)])
    ap = argparse.ArgumentParser(description="Upload ABDM/CDCI flat files to R2 and PostgreSQL.")
    ap.add_argument("command", choices=["r2", "postgres", "all"])
    ap.add_argument("--dir", dest="data_dir", default=str(DEFAULT_ABDM_DIR))
    ap.add_argument("--dsn", default=None)
    ap.add_argument("--truncate", action="store_true", help="Truncate abdm tables before loading.")
    args = ap.parse_args(argv)

    if args.command in ("r2", "all"):
        upload_abdm_raw_to_r2(args.data_dir)
    if args.command in ("postgres", "all"):
        load_abdm_to_postgres(args.data_dir, dsn=args.dsn, truncate_first=args.truncate)


if __name__ == "__main__":
    main()