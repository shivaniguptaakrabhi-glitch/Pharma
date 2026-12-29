"""Rebuild extracted Bronze medicine records from saved gzip-compressed raw HTML."""

from __future__ import annotations

import argparse
import gzip
import logging
import os
from pathlib import Path
from typing import Any

from bs4 import BeautifulSoup
from dotenv import load_dotenv

from bronze.tata_1mg.crawler import CombinedWriter
from bronze.tata_1mg.extractor import extract_1mg_record
from bronze.tata_1mg.r2_upload import get_s3_client

load_dotenv()
logger = logging.getLogger(__name__)


def infer_source_url(html_text: str, filename: str) -> str:
    """Resolve canonical URL from saved HTML or fall back cleanly from filename/medicine_id."""
    soup = BeautifulSoup(html_text, "lxml")
    can = soup.find("link", rel="canonical")
    if can and can.get("href"):
        return str(can["href"]).strip()
    og = soup.find("meta", property="og:url")
    if og and og.get("content"):
        return str(og["content"]).strip()

    stem = filename[:-8] if filename.endswith(".html.gz") else Path(filename).stem
    if stem.startswith("1mg_generic_"):
        return f"https://www.1mg.com/generics/{stem}"
    if stem.startswith("1mg_otc_"):
        return f"https://www.1mg.com/otc/{stem}"
    return f"https://www.1mg.com/drugs/{stem}"


def reparse_local_dir(
    raw_dir: Path,
    output_path: Path,
    fmt: str = "json",
) -> dict[str, Any]:
    """Read all *.html.gz files from local raw_dir, re-extract, and write output JSON/JSONL."""
    files = sorted(p for p in Path(raw_dir).iterdir() if p.is_file() and p.name.endswith(".html.gz"))
    processed = 0
    rebuilt = 0
    skipped = 0

    writer = CombinedWriter(output_path, fmt=fmt)
    try:
        for path in files:
            processed += 1
            with gzip.open(path, "rb") as gz:
                html_text = gz.read().decode("utf-8", errors="replace")
            url = infer_source_url(html_text, path.name)
            record = extract_1mg_record(url, html_text)
            if record is not None:
                writer.write(record)
                rebuilt += 1
            else:
                skipped += 1
    finally:
        writer.close()

    return {"processed": processed, "rebuilt": rebuilt, "skipped": skipped, "output": str(output_path)}


def reparse_from_r2(
    bucket: str,
    prefix: str,
    output_path: Path,
    fmt: str = "json",
) -> dict[str, Any]:
    """Stream *.html.gz objects under s3://<bucket>/<prefix>/raw/ and rebuild records."""
    s3 = get_s3_client()
    raw_prefix = f"{prefix.rstrip('/')}/raw/"
    paginator = s3.get_paginator("list_objects_v2")

    processed = 0
    rebuilt = 0
    skipped = 0
    writer = CombinedWriter(output_path, fmt=fmt)
    try:
        for page in paginator.paginate(Bucket=bucket, Prefix=raw_prefix):
            for obj in page.get("Contents", []) or []:
                key = str(obj.get("Key") or "")
                if not key.endswith(".html.gz"):
                    continue
                processed += 1
                resp = s3.get_object(Bucket=bucket, Key=key)
                body = resp["Body"]
                try:
                    raw_bytes = body.read()
                finally:
                    body.close()
                html_text = gzip.decompress(raw_bytes).decode("utf-8", errors="replace")
                url = infer_source_url(html_text, Path(key).name)
                record = extract_1mg_record(url, html_text)
                if record is not None:
                    writer.write(record)
                    rebuilt += 1
                else:
                    skipped += 1
    finally:
        writer.close()

    return {"processed": processed, "rebuilt": rebuilt, "skipped": skipped, "output": str(output_path)}


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Rebuild Bronze records from saved .html.gz raw HTML files.")
    parser.add_argument("--raw-dir", type=Path, default=Path("output/raw"))
    parser.add_argument("--from-r2", action="store_true", help="Read .html.gz files from R2 <prefix>/raw/ instead of local disk.")
    parser.add_argument("--bucket", default=os.getenv("R2_BUCKET_NAME") or os.getenv("S3_BUCKET_NAME"))
    parser.add_argument("--prefix", default=os.getenv("R2_PREFIX") or os.getenv("S3_PREFIX", "tata-1mg"))
    parser.add_argument("--output", type=Path, default=Path("output/1mg_data_reparsed.json"))
    parser.add_argument("--format", choices=("json", "jsonl"), default="json")
    args = parser.parse_args()

    if args.from_r2:
        if not args.bucket:
            raise SystemExit("Missing bucket for --from-r2: set R2_BUCKET_NAME or pass --bucket.")
        stats = reparse_from_r2(args.bucket, args.prefix, args.output, fmt=args.format)
    else:
        stats = reparse_local_dir(args.raw_dir, args.output, fmt=args.format)

    logger.info("Reparse complete: %s", stats)


if __name__ == "__main__":
    main()
