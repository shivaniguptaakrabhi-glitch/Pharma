from __future__ import annotations

import argparse
import gzip
import io
import json
import logging
import mimetypes
import os
import re
import sys
import time
import zlib
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path, PureWindowsPath

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config
from botocore.exceptions import ClientError
from dotenv import load_dotenv

load_dotenv()
logger = logging.getLogger(__name__)

# Folder layout inside the bucket. Check these against R2_PREFIX and the R2 resource in
# pharma_pipeline/resources.py: silver only sees partitions under the prefix it expects.
_BASE = (os.getenv("R2_PREFIX") or "1mg").strip("/")
RAW_PREFIX = f"{_BASE}/raw"
PARTITIONS_PREFIX = f"{_BASE}/partitions"
IMAGES_PREFIX = f"{_BASE}/images"
STATE_KEY = f"{_BASE}/_state/repartitioned.json"
DEFAULT_DATA_FILE = "output/1mg_data.json"
MAX_CONSECUTIVE_FAILURES = 5
BATCH_FILE = "_batch.json"

TRANSFER_CONFIG = TransferConfig(
    multipart_threshold=16 * 1024 * 1024,
    multipart_chunksize=16 * 1024 * 1024,
    max_concurrency=10,
)


class R2PipelineError(RuntimeError):
    """A pipeline step cannot continue (bad input, too many failures, missing setting)."""


# --------------------------------------------------------------------------------------
# Client and shared helpers
# --------------------------------------------------------------------------------------

def get_r2_endpoint_url() -> str | None:
    """Cloudflare R2 endpoint from R2_ENDPOINT_URL, R2_ACCOUNT_ID or R2_API_ENDPOINT."""
    endpoint = os.getenv("R2_ENDPOINT_URL") or os.getenv("S3_ENDPOINT_URL")
    if not endpoint and os.getenv("R2_ACCOUNT_ID"):
        endpoint = f"https://{os.environ['R2_ACCOUNT_ID'].strip()}.r2.cloudflarestorage.com"
    if not endpoint and os.getenv("R2_API_ENDPOINT"):
        # R2_API_ENDPOINT ends with /<bucket>; drop that last part
        endpoint = os.environ["R2_API_ENDPOINT"].rstrip("/").rsplit("/", 1)[0]
    if endpoint:
        return endpoint.strip().strip('"').strip("'").rstrip("/")
    return None


def default_bucket() -> str | None:
    """Bucket name from R2_BUCKET_NAME, or from the end of R2_API_ENDPOINT."""
    for name in ("R2_BUCKET_NAME", "S3_BUCKET_NAME"):
        if os.getenv(name):
            return os.environ[name].strip()
    if os.getenv("R2_API_ENDPOINT"):
        return os.environ["R2_API_ENDPOINT"].rstrip("/").rsplit("/", 1)[1]
    return None


def get_s3_client():
    """boto3 client for R2 with long timeouts (the default 60 s is too short for big files).

    No session token is sent: R2 API keys do not use one, and a token next to normal keys
    makes R2 answer InvalidArgument: X-Amz-Security-Token.
    """
    access_key = os.getenv("R2_ACCESS_KEY_ID") or os.environ["AWS_ACCESS_KEY_ID"]
    secret_key = os.getenv("R2_SECRET_ACCESS_KEY") or os.environ["AWS_SECRET_ACCESS_KEY"]
    endpoint_url = get_r2_endpoint_url()
    if not endpoint_url:
        raise R2PipelineError("No R2 endpoint found. Set R2_ENDPOINT_URL (or R2_API_ENDPOINT) in .env")
    return boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        region_name=os.getenv("R2_REGION") or os.getenv("AWS_DEFAULT_REGION") or "auto",
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=30,
            read_timeout=300,
            max_pool_connections=64,
            retries={"max_attempts": 5, "mode": "standard"},
        ),
    )


def list_existing_keys(s3, bucket: str, prefix: str) -> set[str]:
    """All object keys under `prefix` (paginated list_objects_v2)."""
    clean_prefix = prefix.strip("/")
    if clean_prefix:
        clean_prefix = f"{clean_prefix}/"
    keys: set[str] = set()
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=clean_prefix):
        for obj in page.get("Contents", []):
            key = obj.get("Key")
            if key:
                keys.add(key)
    return keys


# --------------------------------------------------------------------------------------
# Functions the Dagster asset and the silver stage call (kept from the colleague's file)
# --------------------------------------------------------------------------------------

def upload_file_to_s3(local_path: Path, bucket: str, s3_key: str, *, s3_client=None) -> str:
    """Upload a JSON/JSONL or binary file using multipart streaming."""
    local_path = Path(local_path)
    s3 = s3_client if s3_client is not None else get_s3_client()
    s3.head_bucket(Bucket=bucket)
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
    )
    uri = f"s3://{bucket}/{s3_key}"
    logger.info("Uploaded file -> %s", uri)
    return uri


def _upload_one_image(s3, img_path: Path, bucket: str, prefix: str, existing_keys: set[str]) -> bool:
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
    prefix: str = IMAGES_PREFIX,
    max_workers: int = 32,
    skip_existing: bool = True,
    *,
    s3_client=None,
) -> int:
    """Upload a local folder of images concurrently, skipping keys already in R2."""
    images_dir = Path(images_dir)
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
        futures = [pool.submit(_upload_one_image, s3, p, bucket, prefix, existing_keys) for p in files]
        for fut in as_completed(futures):
            if fut.result():
                uploaded += 1
    logger.info("Uploaded %d new images (local total: %d) -> s3://%s/%s/", uploaded, len(files), bucket, prefix)
    return uploaded


def upload_raw_html_to_s3(
    raw_dir: Path,
    bucket: str,
    prefix: str = RAW_PREFIX,
    max_workers: int = 32,
    skip_existing: bool = True,
    *,
    s3_client=None,
) -> int:
    """Upload gzipped raw HTML files (<medicine_id>.html.gz) concurrently."""
    raw_dir = Path(raw_dir)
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


# --------------------------------------------------------------------------------------
# Step: images from the `medicines` table -> R2, then image_key in Postgres  (your r2_upload.py)
# --------------------------------------------------------------------------------------

_BACKFILL_SQL = """
SELECT medicine_id,
       COALESCE(raw_data->>'source_product_id',
                replace(medicine_id, '1mg_drug_', '')) AS src_id,
       raw_data->>'local_image_path'                    AS local_path,
       COALESCE(product_image_url, raw_data->>'product_image_url') AS url
FROM medicines
WHERE image_key IS NULL
  AND (raw_data->>'local_image_path' IS NOT NULL
       OR raw_data->>'product_image_url' IS NOT NULL
       OR product_image_url IS NOT NULL)
ORDER BY medicine_id
"""


def _connect_db(connect_timeout: int = 15, application_name: str | None = None):
    import psycopg2

    kwargs = {"connect_timeout": connect_timeout}
    if application_name:
        kwargs["application_name"] = application_name
    dsn = os.getenv("DATABASE_URL")
    if dsn:
        return psycopg2.connect(dsn, **kwargs)
    return psycopg2.connect(**_db_config(), **kwargs)

def _db_config() -> dict:
    return dict(
        host=os.environ["PG_HOST"],
        port=os.environ.get("PG_PORT", "5432"),
        dbname=os.environ["PG_NAME"],
        user=os.environ["PG_USER"],
        password=os.environ["PG_PASSWORD"],
    )


def _read_image(local_path, url, project_root: Path):
    """(bytes, extension, content_type) from the local file, else from the 1mg URL."""
    import requests  # imported here so this module loads without it

    if local_path:
        rel = Path(*PureWindowsPath(local_path).parts)
        f = project_root / rel
        if f.is_file() and f.stat().st_size > 0:
            ct = mimetypes.guess_type(f.name)[0] or "image/jpeg"
            return f.read_bytes(), f.suffix.lower(), ct
    if url and url.startswith("http") and "r2.cloudflarestorage.com" not in url:
        r = requests.get(url, timeout=30)
        ct = r.headers.get("Content-Type", "").split(";")[0]
        if r.ok and r.content and ct.startswith("image/"):
            ext = mimetypes.guess_extension(ct) or ".jpg"
            return r.content, (".jpg" if ext == ".jpe" else ext), ct
    return None


def _backfill_one(row, s3, bucket: str, public_base: str, project_root: Path, images_prefix: str):

    medicine_id, src_id, local_path, url = row
    try:
        got = _read_image(local_path, url, project_root)
    except Exception as e:
        return medicine_id, f"download_failed: {e}"
    if not got:
        return medicine_id, "no_image_found"

    body, ext, content_type = got
    key = f"{images_prefix.rstrip('/')}/{src_id}{ext}"
    uploaded = False
    try:
        s3.upload_fileobj(io.BytesIO(body), bucket, key, ExtraArgs={"ContentType": content_type})
        uploaded = True

        head = s3.head_object(Bucket=bucket, Key=key)
        if head["ContentLength"] != len(body):
            raise RuntimeError("size mismatch after upload")

        conn = _connect_db()
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "UPDATE medicines SET image_key = %s, r2_image_url = %s WHERE medicine_id = %s",
                        (key, f"{public_base}/{key}" if public_base else None, medicine_id),
                    )
                    if cur.rowcount != 1:
                        raise RuntimeError("DB row not updated")
        finally:
            conn.close()
        return medicine_id, "ok"

    except Exception as e:
        if uploaded:
            try:
                s3.delete_object(Bucket=bucket, Key=key)
            except Exception:
                pass
        return medicine_id, f"failed: {e}"


def backfill_images(
    limit: int | None = None,
    workers: int = 3,
    *,
    bucket: str | None = None,
    s3_client=None,
    images_prefix: str = IMAGES_PREFIX,
) -> dict[str, int]:
    """Upload the image of every `medicines` row without image_key, then store image_key in Postgres."""

    bucket = bucket or default_bucket()
    if not bucket:
        raise R2PipelineError("Missing bucket: set R2_BUCKET_NAME (or R2_API_ENDPOINT) in .env")
    s3 = s3_client if s3_client is not None else get_s3_client()
    public_base = os.getenv("R2_PUBLIC_BASE_URL", "").rstrip("/")
    project_root = Path(os.getenv("PROJECT_ROOT", "."))

    sql = _BACKFILL_SQL + (f" LIMIT {int(limit)}" if limit else "")
    conn = _connect_db()
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            rows = cur.fetchall()
    finally:
        conn.close()
    logger.info("%d rows to process", len(rows))

    stats: dict[str, int] = {}

    def work(row):
        return _backfill_one(row, s3, bucket, public_base, project_root, images_prefix)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for i, (mid, status) in enumerate(pool.map(work, rows), 1):
            name = status.split(":")[0]
            stats[name] = stats.get(name, 0) + 1
            if status != "ok":
                logger.info("%s %s", mid, status)
            if i % 100 == 0:
                logger.info("%d %s", i, stats)
    logger.info("DONE %s", stats)
    return stats


def presign(key: str, *, bucket: str | None = None, s3_client=None) -> str:
    """One-hour download link for an object."""
    bucket = bucket or default_bucket()
    s3 = s3_client if s3_client is not None else get_s3_client()
    return s3.generate_presigned_url(
        "get_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=3600
    )


# --------------------------------------------------------------------------------------
# Step: data.json -> gzip batches in R2  (your r2_dataupload.py)
# --------------------------------------------------------------------------------------

_decoder = json.JSONDecoder()


def parse_line(line: str) -> list:
    """The JSON object(s) on one line; tolerates trailing commas."""
    s, i, out = line.strip(), 0, []
    while i < len(s):
        if s[i] in ", \t":
            i += 1
            continue
        obj, i = _decoder.raw_decode(s, i)
        out.append(obj)
    return out


def existing_batches(s3, bucket: str, prefix: str) -> set[int]:
    """Batch numbers already in R2 (.json or .json.gz)."""
    nums: set[int] = set()
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=f"{prefix}_part_"):
        for obj in page.get("Contents", []):
            m = re.search(r"_part_(\d+)\.json", obj["Key"])
            if m:
                nums.add(int(m.group(1)))
    return nums


def read_batches(path: Path, batch_size: int, limit: int | None):
    """Stream the file: yield (batch_number, [raw lines]) of batch_size records."""
    batch, n, seen = [], 0, 0
    with path.open(encoding="utf-8") as f:
        for line in f:
            if line.strip() in ("", "[", "]"):
                continue
            batch.append(line)
            seen += 1
            if len(batch) == batch_size:
                n += 1
                yield n, batch
                batch = []
            if limit and seen >= limit:
                break
    if batch:
        yield n + 1, batch


def _upload_batch(s3, bucket: str, item):
    """Compress and upload one batch. item = (key, raw_lines). Returns (key, status)."""
    key, lines = item
    try:
        batch = [rec for line in lines for rec in parse_line(line)]
        raw = json.dumps(batch, ensure_ascii=False).encode("utf-8")
        body = gzip.compress(raw, compresslevel=6)
    except Exception as e:
        return key, f"failed: bad json line: {e}"

    uploaded = False
    try:
        s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/gzip")
        uploaded = True
        head = s3.head_object(Bucket=bucket, Key=key)
        if head["ContentLength"] != len(body):
            raise RuntimeError("size mismatch after upload")
        return key, "ok"
    except Exception as e:
        if uploaded:
            try:
                s3.delete_object(Bucket=bucket, Key=key)
            except Exception:
                pass
        return key, f"failed: {e}"


def upload_data_batches(
    file: str | Path = DEFAULT_DATA_FILE,
    limit: int | None = None,
    workers: int = 3,
    batch_size: int = 100,
    start_batch: int = 1,
    *,
    bucket: str | None = None,
    s3_client=None,
    raw_prefix: str = RAW_PREFIX,
) -> dict[str, int]:
    """Cut the data file into batches of records, gzip them and upload to <raw_prefix>/<name>_part_NNNNN.json.gz.

    Batches already in R2 are skipped, so a second run only uploads what is new.
    """
    path = Path(file)
    if not path.is_file():
        raise R2PipelineError(f"File not found: {path.resolve()}")
    bucket = bucket or default_bucket()
    if not bucket:
        raise R2PipelineError("Missing bucket: set R2_BUCKET_NAME (or R2_API_ENDPOINT) in .env")
    s3 = s3_client if s3_client is not None else get_s3_client()

    prefix = f"{raw_prefix.rstrip('/')}/{path.stem}"
    already = existing_batches(s3, bucket, prefix)
    logger.info("%d batches already in R2", len(already))

    stats: dict[str, int] = {}
    done = skipped = fails_in_row = 0
    pending: deque = deque()

    def collect():
        nonlocal done, fails_in_row
        key, status = pending.popleft().result()
        name = status.split(":")[0]
        stats[name] = stats.get(name, 0) + 1
        done += 1
        if status != "ok":
            logger.info("%s %s", key, status)
            fails_in_row += 1
            if stats[name] == 1:
                logger.warning("FIRST ERROR  %s  %s", key, status)
            if fails_in_row >= MAX_CONSECUTIVE_FAILURES:
                raise R2PipelineError(f"Stopping: {fails_in_row} failures in a row. Last: {status}")
        else:
            fails_in_row = 0
        if done % 10 == 0:
            logger.info("%d %s", done, stats)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for n, lines in read_batches(path, batch_size, limit):
            if n < start_batch or n in already:
                skipped += 1
                continue
            key = f"{prefix}_part_{n:05d}.json.gz"
            pending.append(pool.submit(_upload_batch, s3, bucket, (key, lines)))
            if len(pending) >= workers * 2:  # keep memory bounded
                collect()
        while pending:
            collect()

    stats["skipped"] = skipped
    logger.info("DONE %s", stats)
    return stats


# --------------------------------------------------------------------------------------
# Step: raw batches -> part_XX.json  (your repartition_raw.py)
# --------------------------------------------------------------------------------------

def load_state(s3, bucket: str, key: str) -> dict[str, str]:
    """{raw_key: last_modified_iso} for raw objects already repartitioned."""
    try:
        body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in ("NoSuchKey", "404", "NotFound"):
            return {}
        raise
    return json.loads(body.decode("utf-8")).get("processed", {})


def save_state(s3, bucket: str, key: str, processed: dict[str, str]) -> None:
    payload = {"updated_at": datetime.now(timezone.utc).isoformat(), "processed": processed}
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(payload, indent=1).encode("utf-8"),
        ContentType="application/json",
    )


def raw_objects(s3, bucket: str, prefix: str):
    """Yield (key, last_modified_iso) for every .json / .json.gz (and .jsonl) object under prefix."""
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith((".json", ".json.gz", ".jsonl", ".jsonl.gz")):
                yield obj["Key"], obj["LastModified"].isoformat()


def read_records(s3, bucket: str, key: str):
    """Stream one object and yield its records one at a time (one record per line, optional [ ] and commas)."""
    body = s3.get_object(Bucket=bucket, Key=key)["Body"]
    raw = gzip.GzipFile(fileobj=body) if key.endswith(".gz") else body
    with io.TextIOWrapper(raw, encoding="utf-8-sig") as text:
        for line_number, line in enumerate(text, 1):
            line = line.strip().rstrip(",").strip()
            if not line or line in ("[", "]"):
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError as exc:
                raise R2PipelineError(
                    f"{key}, line {line_number}: not a complete JSON record ({exc.msg}). "
                    "If the file is a pretty-printed array, it needs a streaming JSON parser (ijson)."
                )
            if isinstance(obj, list):  # a whole array on one line
                yield from (r for r in obj if isinstance(r, dict))
            elif isinstance(obj, dict):
                yield obj


def load_image_map(s3, bucket: str, prefix: str) -> dict[str, str]:
    """{product_id: key} for every image already in R2 (one listing of the images folder)."""
    prefix = prefix.rstrip("/") + "/"
    images: dict[str, str] = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            stem = Path(obj["Key"]).stem
            images[stem.replace("1mg_drug_", "")] = obj["Key"]
    logger.info("%d images found under %s", len(images), prefix)
    return images


def iter_remote_lines(s3, bucket: str, key: str):
    """Yield the record lines of an EXISTING partition in R2, streamed, so old data is kept."""
    try:
        body = s3.get_object(Bucket=bucket, Key=key)["Body"]
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in ("NoSuchKey", "404", "NotFound"):
            return
        raise
    with io.TextIOWrapper(body, encoding="utf-8-sig") as text:
        for line_number, line in enumerate(text, 1):
            line = line.strip().rstrip(",").strip()
            if not line or line in ("[", "]"):
                continue
            if not line.startswith("{"):
                raise R2PipelineError(
                    f"{key}, line {line_number}: the existing partition is not one record per line, "
                    "so new data cannot be added to it safely. Ask your colleague about the layout, "
                    "or use no_merge / --no-merge to replace the partition."
                )
            yield line
            
def iter_base_lines(s3, args, build_dir: Path, i: int, dest: str):
    """Old records of partition i: from the local copy if it matches R2 exactly, else streamed from R2."""
    local = build_dir / f"part_{i:02d}.json"
    if local.is_file() and local.stat().st_size == remote_size(s3, args.bucket, dest):
        logger.info("part_%02d: using local copy (same size as R2)", i)
        with open(local, "r", encoding="utf-8-sig") as text:
            for line_number, line in enumerate(text, 1):
                line = line.strip().rstrip(",").strip()
                if not line or line in ("[", "]"):
                    continue
                if not line.startswith("{"):
                    raise R2PipelineError(f"{local}, line {line_number}: not one record per line.")
                yield line
    else:
        logger.info("part_%02d: local copy missing or differs from R2, streaming from R2", i)
        yield from iter_remote_lines(s3, args.bucket, dest)


def merge_partition(s3, args, build_dir: Path, i: int, new_ids: set[str]):
    """part_XX.json = the records already in R2 + the new ones (a new record replaces an old one with the same medicine_id)."""
    dest = f"{args.out_prefix.rstrip('/')}/part_{i:02d}.json"
    new_path = build_dir / f"part_{i:02d}.new.jsonl"
    tmp = build_dir / f"part_{i:02d}.json.tmp"
    kept = replaced = added = 0
    with open(tmp, "w", encoding="utf-8") as out:
        out.write("[\n")
        first = True

        def emit(line: str):
            nonlocal first
            if not first:
                out.write(",\n")
            out.write(line)
            first = False

        if not args.no_merge:
            for line in iter_base_lines(s3, args, build_dir, i, dest):
                if new_ids and str(json.loads(line).get("medicine_id") or "").strip() in new_ids:
                    replaced += 1
                    continue
                emit(line)
                kept += 1
        with open(new_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.rstrip("\n")
                if line:
                    emit(line)
                    added += 1
        out.write("\n]\n")
    new_path.unlink(missing_ok=True)
    tmp.replace(build_dir / f"part_{i:02d}.json")
    return kept, replaced, added


def build_partitions(s3, args, build_dir: Path, state: dict[str, str]) -> bool:
    """Read the NEW raw objects and ADD their records to the partitions (old records are kept).

    Writes part_XX.json into build_dir. Returns False if nothing is new.
    """
    everything = list(raw_objects(s3, args.bucket, args.raw_prefix))
    new = [(k, lm) for k, lm in everything if state.get(k) != lm]
    logger.info("%d raw objects under %s; %d new/changed since last run", len(everything), args.raw_prefix, len(new))
    if not new:
        return False

    new.sort(key=lambda x: x[1], reverse=True)  # newest first: newest record wins duplicates
    if args.limit_parts:
        new = new[: args.limit_parts]

    images = {} if args.no_images else load_image_map(s3, args.bucket, args.images_prefix)

    counts = [0] * args.total
    new_ids: list[set[str]] = [set() for _ in range(args.total)]
    seen: set[str] = set()
    dupes = no_id = with_image = 0

    # Step 1: the NEW records go into small local files, one per partition.
    new_paths = [build_dir / f"part_{i:02d}.new.jsonl" for i in range(1, args.total + 1)]
    files = [open(p, "w", encoding="utf-8") for p in new_paths]
    try:
        for n, (key, _lm) in enumerate(new, 1):
            for rec in read_records(s3, args.bucket, key):
                mid = str(rec.get("medicine_id") or "").strip()
                if mid:
                    if mid in seen:
                        dupes += 1
                        continue
                    seen.add(mid)
                else:
                    no_id += 1  # kept, but cannot be de-duplicated

                # add the R2 image to the record so the silver / normalise stage can use it
                src_id = str(rec.get("source_product_id") or mid.replace("1mg_drug_", "")).strip()
                image_key = images.get(src_id)
                if image_key:
                    rec["image_key"] = image_key
                    if args.public_base:
                        rec["r2_image_url"] = f"{args.public_base}/{image_key}"
                    with_image += 1

                url = str(rec.get("source_url") or "").strip()
                slot = zlib.crc32((url or mid).encode("utf-8")) % args.total
                files[slot].write(json.dumps(rec, ensure_ascii=False) + "\n")
                counts[slot] += 1
                if mid:
                    new_ids[slot].add(mid)
            if n % 200 == 0:
                logger.info("read %d/%d objects", n, len(new))
    finally:
        for f in files:
            f.close()

    if sum(counts) == 0:
        for p in new_paths:
            p.unlink(missing_ok=True)
        raise R2PipelineError("The new raw objects contain no records - nothing built.")

    # Step 2: every partition = what is already in R2 + the new records.
    total_now = kept_all = replaced_all = 0
    empty = []
    for i in range(1, args.total + 1):
        kept, replaced, added = merge_partition(s3, args, build_dir, i, new_ids[i - 1])
        kept_all += kept
        replaced_all += replaced
        total_now += kept + added
        if kept + added == 0:
            empty.append(i)

    (build_dir / BATCH_FILE).write_text(json.dumps(dict(new)), encoding="utf-8")

    if empty:
        logger.warning(
            "partitions with 0 records: %s. The pipeline expects >= 1 record in each part_XX.json.", empty
        )
    logger.info("BUILT: %d new records added to %d files in %s", sum(counts), args.total, build_dir)
    logger.info(
        "old records kept: %d, old versions replaced: %d, records now in the partitions: %d",
        kept_all, replaced_all, total_now,
    )
    logger.info("%d duplicate medicine_id skipped, %d records without medicine_id", dupes, no_id)
    if not args.no_images:
        logger.info("IMAGES: %d of %d new records got image_key", with_image, sum(counts))
    return True


class _Progress:
    def __init__(self, name: str, size: int):
        self.name, self.size, self.done, self._last = name, size, 0, 0.0

    def __call__(self, nbytes: int):
        self.done += nbytes
        now = time.time()
        if now - self._last > 5 or self.done >= self.size:
            self._last = now
            logger.info(
                "  %s: %.0f/%.0f MB (%.0f%%)",
                self.name, self.done / 1e6, self.size / 1e6, self.done * 100 / max(self.size, 1),
            )


def remote_size(s3, bucket: str, key: str) -> int | None:
    try:
        return s3.head_object(Bucket=bucket, Key=key)["ContentLength"]
    except ClientError:
        return None


def upload_partitions(s3, args, build_dir: Path) -> None:
    """Upload part_XX.json files, retrying each one."""
    transfer = TransferConfig(
        multipart_threshold=16 * 1024 * 1024,
        multipart_chunksize=8 * 1024 * 1024,
        max_concurrency=args.upload_concurrency,
    )
    out_prefix = args.out_prefix.rstrip("/")
    for i in range(1, args.total + 1):
        path = build_dir / f"part_{i:02d}.json"
        if not path.is_file():
            raise R2PipelineError(f"Missing local file {path}. Run without upload_only / --upload-only first.")
        size = path.stat().st_size
        dest = f"{out_prefix}/part_{i:02d}.json"

        for attempt in range(1, args.retries + 1):
            try:
                s3.upload_file(
                    str(path), args.bucket, dest,
                    ExtraArgs={"ContentType": "application/json"},
                    Config=transfer,
                    Callback=_Progress(path.name, size),
                )
                if remote_size(s3, args.bucket, dest) != size:
                    raise RuntimeError("size mismatch after upload")
                logger.info("uploaded %s", dest)
                break
            except Exception as exc:  # network timeouts, resets, size mismatch
                logger.warning("attempt %d/%d failed: %s: %s", attempt, args.retries, type(exc).__name__, str(exc)[:120])
                if attempt == args.retries:
                    raise R2PipelineError(f"Giving up on {dest}. Rerun with upload_only / --upload-only to continue.")
                time.sleep(5 * attempt)
    logger.info("UPLOAD DONE")


def default_repartition_args(**overrides) -> argparse.Namespace:
    """Default settings of the repartition step; override any of them by keyword."""
    values = dict(
        bucket=default_bucket(),
        raw_prefix=RAW_PREFIX.rstrip("/") + "/",
        out_prefix=PARTITIONS_PREFIX,
        images_prefix=IMAGES_PREFIX.rstrip("/") + "/",
        public_base=os.getenv("R2_PUBLIC_BASE_URL", "").strip().rstrip("/"),
        no_merge=False,
        no_images=False,
        state_key=STATE_KEY,
        total=10,
        full=False,
        no_state=False,
        limit_parts=None,
        build_dir=Path("output/partitions"),
        upload_only=False,
        skip_upload=False,
        upload_concurrency=2,
        retries=5,
    )
    unknown = set(overrides) - set(values)
    if unknown:
        raise TypeError(f"Unknown repartition setting(s): {sorted(unknown)}")
    values.update(overrides)
    return argparse.Namespace(**values)


def run_repartition(args: argparse.Namespace, *, s3_client=None) -> bool:
    """Build and upload the partitions. Returns True if partitions were uploaded."""
    if not args.bucket:
        raise R2PipelineError("Missing bucket: set R2_BUCKET_NAME in .env or pass bucket / --bucket.")
    if args.total < 1:
        raise R2PipelineError("total must be >= 1")
    if args.upload_only and args.skip_upload:
        raise R2PipelineError("Choose either upload_only or skip_upload, not both.")

    use_state = not (args.no_state or args.limit_parts)
    s3 = s3_client if s3_client is not None else get_s3_client()
    args.build_dir = Path(args.build_dir)
    args.build_dir.mkdir(parents=True, exist_ok=True)

    if not args.upload_only:
        state = {} if (args.full or args.no_state) else load_state(s3, args.bucket, args.state_key)
        if not build_partitions(s3, args, args.build_dir, state):
            logger.info("Nothing new to process. Partitions in R2 were left untouched.")
            return False

    if args.skip_upload:
        logger.info("Built locally; run with upload_only / --upload-only to upload and record the state.")
        return False

    upload_partitions(s3, args, args.build_dir)

    if use_state:
        batch_path = args.build_dir / BATCH_FILE
        if batch_path.is_file():
            processed = load_state(s3, args.bucket, args.state_key)
            processed.update(json.loads(batch_path.read_text(encoding="utf-8")))
            save_state(s3, args.bucket, args.state_key, processed)
            logger.info("STATE SAVED: %d raw objects recorded in %s", len(processed), args.state_key)
        else:
            logger.info("No local batch record found; state file not updated.")
    else:
        logger.info("State file not updated (no_state or limit_parts).")
    return True


def repartition_raw(**overrides) -> bool:
    """Shortcut for Dagster: repartition_raw(total=10) or repartition_raw(no_merge=True, skip_upload=True)."""
    s3_client = overrides.pop("s3_client", None)
    return run_repartition(default_repartition_args(**overrides), s3_client=s3_client)


# --------------------------------------------------------------------------------------
# Step: data.json -> `medicines` table in Postgres  (your postgres.py, made safe for production)
# --------------------------------------------------------------------------------------

class PostgresLoadError(R2PipelineError):
    """The medicines loader cannot run (file missing, another loader already running)."""


# One statement per batch. A row is only written when something in it changed, and
# RETURNING (xmax = 0) tells inserted rows (True) from updated rows (False). image_key and
# r2_image_url are not touched, so the image step keeps its work.
_MEDICINES_UPSERT = """
INSERT INTO medicines (
    medicine_id, medicine_name, brand_name, medicine_type, mrp, product_image_url, raw_data
)
VALUES %s
ON CONFLICT (medicine_id) DO UPDATE SET
    medicine_name     = EXCLUDED.medicine_name,
    brand_name        = EXCLUDED.brand_name,
    medicine_type     = EXCLUDED.medicine_type,
    mrp               = EXCLUDED.mrp,
    product_image_url = EXCLUDED.product_image_url,
    raw_data          = EXCLUDED.raw_data
WHERE (medicines.medicine_name, medicines.brand_name, medicines.medicine_type, medicines.mrp,
       medicines.product_image_url, medicines.raw_data)
      IS DISTINCT FROM
      (EXCLUDED.medicine_name, EXCLUDED.brand_name, EXCLUDED.medicine_type, EXCLUDED.mrp,
       EXCLUDED.product_image_url, EXCLUDED.raw_data)
RETURNING (xmax = 0) AS inserted
"""
_MEDICINES_TEMPLATE = "(%s, %s, %s, %s, %s, %s, %s::jsonb)"
_MEDICINES_LOCK = "SELECT pg_try_advisory_lock(hashtext('pharma.medicines_loader'))"


def _medicine_row(medicine: dict, medicine_id: str) -> tuple:
    mrp = medicine.get("mrp")
    return (
        medicine_id,
        medicine.get("medicineName"),
        medicine.get("brand_name"),
        medicine.get("medicine_type"),
        str(mrp) if mrp is not None else None,
        medicine.get("product_image_url"),
        json.dumps(medicine, ensure_ascii=False, default=str),
    )


def _iter_medicines(path: Path, limit: int | None, stats: dict):
    """Yield the medicine records of the file (one or more per line, optional [ ] and commas)."""
    seen = 0
    with path.open(encoding="utf-8-sig") as f:
        for line_number, line in enumerate(f, 1):
            if line.strip() in ("", "[", "]"):
                continue
            try:
                objects = parse_line(line)
            except json.JSONDecodeError as exc:
                stats["invalid_lines"] += 1
                if stats["invalid_lines"] <= 20:
                    logger.warning("Skipping invalid record at line %d: %s", line_number, exc.msg)
                continue
            for obj in objects:
                if not isinstance(obj, dict):
                    stats["invalid_lines"] += 1
                    continue
                stats["read"] += 1
                yield obj
                seen += 1
                if limit and seen >= limit:
                    return


def _count_result(stats: dict, result: list, sent: int) -> None:
    inserted = sum(1 for (flag,) in result if flag)
    stats["inserted"] += inserted
    stats["updated"] += len(result) - inserted
    stats["unchanged"] += sent - len(result)


def _flush_medicines(conn, rows: list[tuple], stats: dict) -> None:
    """Write one batch in one transaction. If it fails, retry row by row so that only the bad rows are lost."""
    from psycopg2.extras import execute_values

    try:
        with conn.cursor() as cur:
            result = execute_values(
                cur, _MEDICINES_UPSERT, rows,
                template=_MEDICINES_TEMPLATE, page_size=len(rows), fetch=True,
            )
        conn.commit()
    except Exception as exc:
        conn.rollback()
        logger.warning("Batch of %d rows failed (%s); retrying row by row", len(rows), str(exc)[:150])
        for row in rows:
            try:
                with conn.cursor() as cur:
                    one = execute_values(
                        cur, _MEDICINES_UPSERT, [row],
                        template=_MEDICINES_TEMPLATE, page_size=1, fetch=True,
                    )
                conn.commit()
            except Exception as row_exc:
                conn.rollback()
                stats["failed"] += 1
                logger.warning("Medicine %s not saved: %s", row[0], str(row_exc)[:150])
                continue
            _count_result(stats, one, 1)
        return
    _count_result(stats, result, len(rows))


def load_medicines_to_postgres(
    file: str | Path = DEFAULT_DATA_FILE,
    batch_size: int = 500,
    limit: int | None = None,
    dry_run: bool = False,
) -> dict[str, int]:
    """Upsert the records of the data file into the `medicines` table (raw_data as jsonb).

    - one transaction per batch of `batch_size` records, so a failure never rolls back rows that were counted as done
    - a batch that fails is retried row by row, so one bad record does not cost its neighbours
    - unchanged rows are not rewritten
    - an advisory lock stops two loaders from running at the same time
    - dry_run=True only reads the file and counts, without opening a database connection
    """
    path = Path(file)
    if not path.is_file():
        raise PostgresLoadError(f"File not found: {path.resolve()}")
    if batch_size < 1:
        raise PostgresLoadError("batch_size must be >= 1")

    stats = dict(read=0, invalid_lines=0, no_id=0, duplicates_in_batch=0,
                 inserted=0, updated=0, unchanged=0, failed=0)

    if dry_run:
        for medicine in _iter_medicines(path, limit, stats):
            if not medicine.get("medicine_id"):
                stats["no_id"] += 1
        logger.info("DRY RUN (nothing written) %s", stats)
        return stats


    conn = _connect_db(application_name="pharma_pipeline")
    try:
        with conn.cursor() as cur:
            cur.execute(_MEDICINES_LOCK)
            if not cur.fetchone()[0]:
                raise PostgresLoadError("Another medicines loader is already running.")
            cur.execute("""
                CREATE TABLE IF NOT EXISTS medicines (
                    medicine_id       TEXT PRIMARY KEY,
                    medicine_name     TEXT,
                    brand_name        TEXT,
                    medicine_type     TEXT,
                    mrp               TEXT,
                    product_image_url TEXT,
                    image_key         TEXT,
                    r2_image_url      TEXT,
                    raw_data          JSONB NOT NULL
                )        
                """)
        conn.commit()

        batch: dict[str, tuple] = {}
        batches_done = 0
        for medicine in _iter_medicines(path, limit, stats):
            medicine_id = medicine.get("medicine_id")
            if not medicine_id:
                stats["no_id"] += 1
                continue
            medicine_id = str(medicine_id)
            if medicine_id in batch:
                stats["duplicates_in_batch"] += 1  # the later record wins, as before
            batch[medicine_id] = _medicine_row(medicine, medicine_id)
            if len(batch) >= batch_size:
                _flush_medicines(conn, list(batch.values()), stats)
                batch.clear()
                batches_done += 1
                if batches_done % 10 == 0:
                    logger.info("%s", stats)
        if batch:
            _flush_medicines(conn, list(batch.values()), stats)
    finally:
        conn.close()  # also releases the advisory lock

    logger.info("DONE %s", stats)
    return stats

# --------------------------------------------------------------------------------------
# Command line
# --------------------------------------------------------------------------------------

def _build_parser() -> argparse.ArgumentParser:
    d = default_repartition_args()
    ap = argparse.ArgumentParser(description="R2 steps of the pipeline.")
    sub = ap.add_subparsers(dest="command", required=True)

    p = sub.add_parser("images", help="Upload images of `medicines` rows and set image_key in Postgres.")
    p.add_argument("--limit", type=int)
    p.add_argument("--workers", type=int, default=3)

    p = sub.add_parser("data", help="Upload the data file to R2 as gzip batches.")
    p.add_argument("file", nargs="?", default=DEFAULT_DATA_FILE)
    p.add_argument("--limit", type=int, help="only read the first N records")
    p.add_argument("--workers", type=int, default=3)
    p.add_argument("--batch-size", type=int, default=100)
    p.add_argument("--start-batch", type=int, default=1, help="skip batches before this number")

    p = sub.add_parser("repartition", help="Repack raw batches into part_XX.json partitions.")
    p.add_argument("--bucket", default=d.bucket)
    p.add_argument("--raw-prefix", default=d.raw_prefix, help="Folder in R2 holding the raw parts.")
    p.add_argument("--out-prefix", default=d.out_prefix, help="Folder in R2 for part_XX.json.")
    p.add_argument("--images-prefix", default=d.images_prefix, help="Folder in R2 holding the images.")
    p.add_argument("--public-base", default=d.public_base, help="Public base URL (for r2_image_url).")
    p.add_argument("--no-merge", action="store_true", help="Replace the partitions instead of adding to them.")
    p.add_argument("--no-images", action="store_true", help="Do not add image_key / r2_image_url to the records.")
    p.add_argument("--state-key", default=d.state_key)
    p.add_argument("--total", type=int, default=d.total, help="Number of partitions (pipeline expects 10).")
    p.add_argument("--full", action="store_true", help="Ignore the state file and process ALL raw objects.")
    p.add_argument("--no-state", action="store_true", help="Do not read or write the state file (for tests).")
    p.add_argument("--limit-parts", type=int, default=None, help="Only read the newest N new raw objects (testing).")
    p.add_argument("--build-dir", type=Path, default=d.build_dir)
    p.add_argument("--upload-only", action="store_true")
    p.add_argument("--skip-upload", action="store_true", help="Build local files only.")
    p.add_argument("--upload-concurrency", type=int, default=d.upload_concurrency)
    p.add_argument("--retries", type=int, default=d.retries)

    p = sub.add_parser("postgres", help="Upsert the data file into the `medicines` table.")
    p.add_argument("file", nargs="?", default=DEFAULT_DATA_FILE)
    p.add_argument("--batch-size", type=int, default=500)
    p.add_argument("--limit", type=int, help="only read the first N records")
    p.add_argument("--dry-run", action="store_true", help="read and count only, write nothing")

    p = sub.add_parser("presign", help="One-hour download link for an object key.")
    p.add_argument("key")
    return ap


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[logging.StreamHandler(sys.stdout), logging.FileHandler("r2_pipeline.log", encoding="utf-8")],
    )
    args = _build_parser().parse_args(argv)
    try:
        if args.command == "images":
            backfill_images(args.limit, args.workers)
        elif args.command == "data":
            upload_data_batches(args.file, args.limit, args.workers, args.batch_size, args.start_batch)
        elif args.command == "repartition":
            ns = vars(args).copy()
            ns.pop("command")
            run_repartition(argparse.Namespace(**ns))
        elif args.command == "postgres":
            load_medicines_to_postgres(args.file, args.batch_size, args.limit, args.dry_run)
        elif args.command == "presign":
            print(presign(args.key))
    except R2PipelineError as exc:
        raise SystemExit(str(exc))

if __name__ == "__main__":
    main()