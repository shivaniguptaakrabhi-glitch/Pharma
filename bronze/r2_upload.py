"""Amazon S3 upload and client helper using boto3 (supports temporary session tokens)."""

from __future__ import annotations

import argparse
import logging
import mimetypes
import os
import tempfile
import zlib
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config
from dotenv import load_dotenv
from dotenv import find_dotenv

_env_path = find_dotenv()
print("Loading .env from:", _env_path or "NOT FOUND")
load_dotenv(_env_path)
logger = logging.getLogger(__name__)

TRANSFER_CONFIG = TransferConfig(
    multipart_threshold=16 * 1024 * 1024,
    multipart_chunksize=16 * 1024 * 1024,
    max_concurrency=10,
)


def get_r2_endpoint_url() -> str | None:
    """Resolve Cloudflare R2 S3-compatible endpoint from R2_ENDPOINT_URL or R2_ACCOUNT_ID."""
    endpoint = os.getenv("R2_ENDPOINT_URL") or os.getenv("R2_ENDPOINT_URL") or os.getenv("S3_ENDPOINT_URL")
    if endpoint:
        return endpoint.rstrip("/")
    account_id = os.getenv("R2_ACCOUNT_ID")
    if account_id:
        return f"https://{account_id.strip()}.r2.cloudflarestorage.com"
    return None


def get_s3_client():
    """Create a boto3 S3-compatible client configured for Cloudflare R2 (or S3)."""
    access_key = os.getenv("R2_ACCESS_KEY_ID") or os.environ["AWS_ACCESS_KEY_ID"]
    secret_key = os.getenv("R2_SECRET_ACCESS_KEY") or os.environ["AWS_SECRET_ACCESS_KEY"]
    session_token = None
    region = os.getenv("R2_REGION") or os.getenv("AWS_DEFAULT_REGION") or "auto"
    endpoint_url = get_r2_endpoint_url()
   
    if not endpoint_url:
        raise SystemExit(
            "No endpoint found. Set R2_ENDPOINT_URL (or R2_ACCOUNT_ID) in .env"
        )

    return boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        region_name=region,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        aws_session_token=session_token,
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=10,
            read_timeout=60,
            max_pool_connections=64,
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )

def list_existing_keys(s3, bucket: str, prefix: str) -> set[str]:
    """List existing object keys under `prefix` using paginated list_objects_v2."""
    clean_prefix = prefix.strip("/")
    if clean_prefix:
        clean_prefix = f"{clean_prefix}/"
    paginator = s3.get_paginator("list_objects_v2")
    keys: set[str] = set()
    for page in paginator.paginate(Bucket=bucket, Prefix=clean_prefix):
        for obj in page.get("Contents", []):
            key = obj.get("Key")
            if key:
                keys.add(key)
    return keys
import sys, threading

class Progress:
    def __init__(self, path):
        self._size = os.path.getsize(path)
        self._done = 0
        self._lock = threading.Lock()

    def __call__(self, nbytes):
        with self._lock:
            self._done += nbytes
            pct = self._done * 100 / self._size
            sys.stdout.write(f"\rUploaded {self._done/1e6:.1f} / {self._size/1e6:.1f} MB ({pct:.1f}%)")
            sys.stdout.flush()

def upload_file_to_s3(local_path: Path, bucket: str, s3_key: str, *, s3_client=None) -> str:
    """Upload a JSON/JSONL or binary file to S3 using multipart streaming."""
    s3 = s3_client if s3_client is not None else get_s3_client()
    # s3.head_bucket(Bucket=bucket)
    if local_path.suffix == ".jsonl":
        content_type = "application/x-ndjson"
    elif local_path.suffix == ".json":
        content_type = "application/json"
    else:
        content_type = mimetypes.guess_type(local_path.name)[0] or "application/octet-stream"

    s3.upload_file(
        Filename=str(local_path),
        Bucket=bucket,
        Key=s3_key,
        ExtraArgs={"ContentType": content_type},
        Config=TRANSFER_CONFIG,
        Callback=Progress(str(local_path)),
    )
    uri = f"s3://{bucket}/{s3_key}"
    logger.info("Uploaded file -> %s", uri)
    return uri

def _upload_one_image(
    s3,
    img_path: Path,
    bucket: str,
    prefix: str,
    existing_keys: set[str],
) -> bool:
    key = f"{prefix.rstrip('/')}/{img_path.name}"
    if key in existing_keys:
        return False

    mime, _ = mimetypes.guess_type(img_path.name)
    s3.upload_file(
        Filename=str(img_path),
        Bucket=bucket,
        Key=key,
        ExtraArgs={"ContentType": mime or "application/octet-stream"},
    )
    return True


def upload_images_to_s3(
    images_dir: Path,
    bucket: str,
    prefix: str = "tata-1mg/images",
    max_workers: int = 32,
    skip_existing: bool = True,
    *,
    s3_client=None,
) -> int:
    """Upload downloaded images concurrently to R2/S3, skipping keys already in storage."""
    if not images_dir.exists():
        return 0

    files = [p for p in images_dir.iterdir() if p.is_file()]
    if not files:
        return 0

    s3 = s3_client if s3_client is not None else get_s3_client()
    s3.head_bucket(Bucket=bucket)
    existing_keys = list_existing_keys(s3, bucket, prefix) if skip_existing else set()

    uploaded = 0
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = [
            pool.submit(_upload_one_image, s3, path, bucket, prefix, existing_keys)
            for path in files
        ]
        for fut in as_completed(futures):
            if fut.result():
                uploaded += 1

    logger.info("Uploaded %d new images (local total: %d) -> s3://%s/%s/", uploaded, len(files), bucket, prefix)
    return uploaded


def upload_partitions_to_s3(
    partitions_dir: Path,
    bucket: str,
    prefix: str = "tata-1mg/partitions",
) -> list[str]:
    """Upload partition files (e.g. part_01.json) from partitions_dir to <prefix>/part_01.json."""
    if not partitions_dir.exists():
        return []
    partition_files = sorted(
        p
        for p in partitions_dir.iterdir()
        if p.is_file() and p.name.startswith("part_") and p.suffix in {".json", ".jsonl"}
    )
    uploaded_keys: list[str] = []
    for path in partition_files:
        key = f"{prefix.rstrip('/')}/{path.name}"
        upload_file_to_s3(path, bucket, key)
        uploaded_keys.append(key)
    return uploaded_keys


upload_shards_to_s3 = upload_partitions_to_s3


def split_s3_json_to_partitions(
    bucket: str,
    source_key: str,
    prefix: str = "tata-1mg",
    total_partitions: int = 10,
    *,
    s3_client: Any = None,
) -> dict[str, Any]:
    """Stream one combined R2 JSON array object into part_01..part_N.json under <prefix>/partitions/."""
    from crawler import CombinedWriter
    from silver.normalize import iter_s3_records

    if total_partitions < 1:
        raise ValueError("total_partitions must be >= 1")

    s3 = s3_client if s3_client is not None else get_s3_client()
    s3.head_bucket(Bucket=bucket)
    target_prefix = f"{prefix.rstrip('/')}/partitions"

    total_records = 0
    counts = {f"part_{i:02d}": 0 for i in range(1, total_partitions + 1)}
    uploaded_keys: list[str] = []

    with tempfile.TemporaryDirectory(prefix="pharma_split_") as tmp_dir:
        tmp_root = Path(tmp_dir)
        writers = [CombinedWriter(tmp_root / f"part_{i:02d}.json", fmt="json") for i in range(1, total_partitions + 1)]
        try:
            for idx, record in enumerate(iter_s3_records(bucket, source_key, fmt="json", s3_client=s3)):
                url = str(record.get("source_url") or "").strip()
                slot = (zlib.crc32(url.encode("utf-8")) % total_partitions) if url else (idx % total_partitions)
                writers[slot].write(record)
                counts[f"part_{slot + 1:02d}"] += 1
                total_records += 1
        finally:
            for w in writers:
                w.close()

        for i in range(1, total_partitions + 1):
            part_file = tmp_root / f"part_{i:02d}.json"
            dest_key = f"{target_prefix}/{part_file.name}"
            upload_file_to_s3(part_file, bucket, dest_key, s3_client=s3)
            uploaded_keys.append(dest_key)

    logger.info(
        "Split s3://%s/%s (%d records) -> %d JSON partitions under %s/",
        bucket,
        source_key,
        total_records,
        len(uploaded_keys),
        target_prefix,
    )
    return {
        "bucket": bucket,
        "source_key": source_key,
        "records_split": total_records,
        "partition_keys": uploaded_keys,
        "counts_per_partition": counts,
    }


def upload_raw_html_to_s3(
    raw_dir: Path,
    bucket: str,
    prefix: str = "tata-1mg/raw",
    max_workers: int = 32,
    skip_existing: bool = True,
    *,
    s3_client=None,
) -> int:
    """Upload gzipped raw HTML files (<medicine_id>.html.gz) concurrently to <prefix>/raw/."""
    if not raw_dir.exists():
        return 0
    files = sorted(p for p in raw_dir.iterdir() if p.is_file() and p.name.endswith(".html.gz"))
    if not files:
        return 0

    s3 = s3_client if s3_client is not None else get_s3_client()
    s3.head_bucket(Bucket=bucket)
    existing_keys = list_existing_keys(s3, bucket, prefix) if skip_existing else set()

    def _upload_one_raw(path: Path) -> bool:
        key = f"{prefix.rstrip('/')}/{path.name}"
        if key in existing_keys:
            return False
        s3.upload_file(
            Filename=str(path),
            Bucket=bucket,
            Key=key,
            ExtraArgs={"ContentType": "application/gzip"},
        )
        return True

    uploaded = 0
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = [pool.submit(_upload_one_raw, p) for p in files]
        for fut in as_completed(futures):
            if fut.result():
                uploaded += 1
    logger.info("Uploaded %d new raw HTML files (local total: %d) -> s3://%s/%s/", uploaded, len(files), bucket, prefix)
    return uploaded


def main() -> None:
    """Upload crawled JSON and downloaded images to Cloudflare R2 (S3-compatible)."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Upload Tata 1mg output JSON and images to Cloudflare R2.")
    parser.add_argument("--bucket", default=os.getenv("R2_BUCKET_NAME") or os.getenv("S3_BUCKET_NAME"))
    parser.add_argument("--prefix", default=os.getenv("R2_PREFIX") or os.getenv("S3_PREFIX", "tata-1mg"))
    parser.add_argument("--json-path", type=Path, default=Path("output/1mg_data.json"))
    parser.add_argument(
        "--partitions-dir",
        "--shards-dir",
        dest="partitions_dir",
        type=Path,
        default=None,
        help="Directory containing part_XX.json partition files.",
    )
    parser.add_argument("--images-dir", type=Path, default=Path("output/images"))
    parser.add_argument("--raw-dir", type=Path, default=Path("output/raw"), help="Directory of saved .html.gz files.")
    parser.add_argument("--s3-key", default=None, help="Explicit R2/S3 key for --json-path (defaults to <prefix>/<filename>).")
    parser.add_argument(
        "--split-s3-key",
        default=None,
        help="Stream one combined R2 JSON array key into <prefix>/partitions/part_01..part_N.json.",
    )
    parser.add_argument("--total-partitions", type=int, default=10, help="Number of JSON partitions for --split-s3-key.")
    parser.add_argument("--workers", type=int, default=32)
    args = parser.parse_args()

    if not args.bucket:
        raise SystemExit("Missing bucket: set R2_BUCKET_NAME (or S3_BUCKET_NAME) in .env or pass --bucket.")

    base_prefix = args.prefix.rstrip("/")
    if args.split_s3_key:
        split_s3_json_to_partitions(
            bucket=args.bucket,
            source_key=args.split_s3_key,
            prefix=base_prefix,
            total_partitions=args.total_partitions,
        )
        return

    if args.partitions_dir is not None:
        upload_partitions_to_s3(args.partitions_dir, bucket=args.bucket, prefix=f"{base_prefix}/partitions")
    elif args.json_path.exists():
        json_key = args.s3_key or f"{base_prefix}/{args.json_path.name}"
        upload_file_to_s3(args.json_path, args.bucket, json_key)
    upload_images_to_s3(
        args.images_dir,
        bucket=args.bucket,
        prefix=f"{base_prefix}/images",
        max_workers=args.workers,
    )
    upload_raw_html_to_s3(
        args.raw_dir,
        bucket=args.bucket,
        prefix=f"{base_prefix}/raw",
        max_workers=args.workers,
    )


if __name__ == "__main__":
    main()
