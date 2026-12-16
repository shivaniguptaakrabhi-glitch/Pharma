from __future__ import annotations
import argparse
import gzip
import io                                    # NEW (streaming read)
import json
import os
import sys
import time
import zlib
from datetime import datetime, timezone
from pathlib import Path

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config
from botocore.exceptions import ClientError
from dotenv import find_dotenv, load_dotenv

load_dotenv(find_dotenv(usecwd=True), override=True)

BATCH_FILE = "_batch.json"


def default_bucket() -> str | None:          # NEW: also works with your R2_API_ENDPOINT
    if os.getenv("R2_BUCKET_NAME"):
        return os.environ["R2_BUCKET_NAME"].strip()
    if os.getenv("R2_API_ENDPOINT"):
        return os.environ["R2_API_ENDPOINT"].rstrip("/").rsplit("/", 1)[1]
    return None


def make_client():
    """S3 client for R2 with long timeouts (the default 60 s read/write timeout is too short)."""
    endpoint = os.getenv("R2_ENDPOINT_URL") or os.getenv("S3_ENDPOINT_URL")
    if not endpoint and os.getenv("R2_ACCOUNT_ID"):
        endpoint = f"https://{os.environ['R2_ACCOUNT_ID'].strip()}.r2.cloudflarestorage.com"
    if not endpoint and os.getenv("R2_API_ENDPOINT"):
        # R2_API_ENDPOINT ends with /<bucket>; drop that last part
        endpoint = os.environ["R2_API_ENDPOINT"].rstrip("/").rsplit("/", 1)[0]
    if not endpoint:
        raise SystemExit("No endpoint found. Set R2_ENDPOINT_URL (or R2_API_ENDPOINT) in .env")
    endpoint = endpoint.strip().strip('"').strip("'").rstrip("/")
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name="auto",
        aws_access_key_id=os.getenv("R2_ACCESS_KEY_ID") or os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.getenv("R2_SECRET_ACCESS_KEY") or os.environ["AWS_SECRET_ACCESS_KEY"],
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=30,
            read_timeout=300,
            max_pool_connections=10,
            retries={"max_attempts": 5, "mode": "standard"},
        ),
    )

def load_state(s3, bucket: str, key: str) -> dict[str, str]:
    """Return {raw_key: last_modified_iso} for raw objects already repartitioned."""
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
        Bucket=bucket, Key=key,
        Body=json.dumps(payload, indent=1).encode("utf-8"),
        ContentType="application/json",
    )


def raw_objects(s3, bucket: str, prefix: str):
    """Yield (key, last_modified_iso) for every .json / .json.gz (and .jsonl) object under prefix."""
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith((".json", ".json.gz", ".jsonl", ".jsonl.gz")):   # CHANGED: + .jsonl
                yield obj["Key"], obj["LastModified"].isoformat()


def read_records(s3, bucket: str, key: str):
    """CHANGED: STREAM one object and yield its records one at a time.

    The old version downloaded the whole object, decompressed it and parsed it in memory.
    For a 2 GB data file that needs many GB of RAM. This one reads line by line.
    Layout: one record per line, optionally inside [ ... ] with trailing commas
    (the layout postgres.py reads). Works for .gz and plain objects.
    """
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
                raise SystemExit(
                    f"{key}, line {line_number}: not a complete JSON record ({exc.msg}). "
                    "If the file is a pretty-printed array, it needs a streaming JSON parser (ijson)."
                )
            if isinstance(obj, list):                 # a whole array on one line (old behaviour)
                yield from (r for r in obj if isinstance(r, dict))
            elif isinstance(obj, dict):
                yield obj


def load_image_map(s3, bucket: str, prefix: str) -> dict[str, str]:
    """NEW: {product_id: key} for every image already in R2 (one listing of the images folder).
    Works for 1mg/images/1001674.jpg and for 1mg/images/1mg_drug_1001674.jpg."""
    prefix = prefix.rstrip("/") + "/"
    images: dict[str, str] = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            stem = Path(obj["Key"]).stem
            images[stem.replace("1mg_drug_", "")] = obj["Key"]
    print(f"{len(images)} images found under {prefix}")
    return images

def iter_remote_lines(s3, bucket: str, key: str):
    """NEW: yield the record lines (one compact JSON record per line) of an EXISTING partition in R2,
    streamed, so the old data can be kept when new data is added."""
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
                raise SystemExit(
                    f"{key}, line {line_number}: the existing partition is not one record per line, "
                    "so new data cannot be added to it safely. Ask your colleague about the layout, "
                    "or use --no-merge to replace the partition.")
            yield line


def merge_partition(s3, args, build_dir: Path, i: int, new_ids: set[str]):
    """NEW: part_XX.json = the records already in R2 + the new records.
    An old record with the same medicine_id as a new one is replaced (the new one wins)."""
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
            for line in iter_remote_lines(s3, args.bucket, dest):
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
    Writes part_XX.json into build_dir. Returns False if nothing is new."""
    everything = list(raw_objects(s3, args.bucket, args.raw_prefix))
    new = [(k, lm) for k, lm in everything if state.get(k) != lm]
    print(f"{len(everything)} raw objects under {args.raw_prefix}; {len(new)} new/changed since last run")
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
                print(f"read {n}/{len(new)} objects")
    finally:
        for f in files:
            f.close()

    if sum(counts) == 0:
        for p in new_paths:
            p.unlink(missing_ok=True)
        raise SystemExit("The new raw objects contain no records - nothing built.")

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
        print(f"WARNING: partitions with 0 records: {empty}. The pipeline expects >= 1 record in each "
              f"part_XX.json. Check with your colleague.")
    print(f"BUILT: {sum(counts)} new records added to {args.total} files in {build_dir}")
    print(f"       old records kept: {kept_all}, old versions replaced by newer ones: {replaced_all}, "
          f"records now in the partitions: {total_now}")
    print(f"       ({dupes} duplicate medicine_id skipped, {no_id} records without medicine_id)")
    if not args.no_images:
        print(f"IMAGES: {with_image} of {sum(counts)} new records got image_key"
              f"{' and r2_image_url' if args.public_base else ''}")
    return True


class Progress:
    def __init__(self, name: str, size: int):
        self.name, self.size, self.done, self._last = name, size, 0, 0.0

    def __call__(self, nbytes: int):
        self.done += nbytes
        now = time.time()
        if now - self._last > 2 or self.done >= self.size:
            self._last = now
            sys.stdout.write(f"\r  {self.name}: {self.done / 1e6:.0f}/{self.size / 1e6:.0f} MB "
                             f"({self.done * 100 / max(self.size, 1):.0f}%)   ")
            sys.stdout.flush()


def remote_size(s3, bucket: str, key: str) -> int | None:
    try:
        return s3.head_object(Bucket=bucket, Key=key)["ContentLength"]
    except ClientError:
        return None


def upload_partitions(s3, args, build_dir: Path) -> None:
    """Upload part_XX.json files, resuming and retrying."""
    transfer = TransferConfig(
        multipart_threshold=16 * 1024 * 1024,
        multipart_chunksize=8 * 1024 * 1024,
        max_concurrency=args.upload_concurrency,
    )
    out_prefix = args.out_prefix.rstrip("/")
    for i in range(1, args.total + 1):
        path = build_dir / f"part_{i:02d}.json"
        if not path.is_file():
            raise SystemExit(f"Missing local file {path}. Run without --upload-only first.")
        size = path.stat().st_size
        dest = f"{out_prefix}/part_{i:02d}.json"

        for attempt in range(1, args.retries + 1):
            try:
                s3.upload_file(
                    str(path), args.bucket, dest,
                    ExtraArgs={"ContentType": "application/json"},
                    Config=transfer,
                    Callback=Progress(path.name, size),
                )
                if remote_size(s3, args.bucket, dest) != size:
                    raise RuntimeError("size mismatch after upload")
                print(f"\nuploaded {dest}")
                break
            except Exception as exc:  # network timeouts, resets, size mismatch
                print(f"\n  attempt {attempt}/{args.retries} failed: {type(exc).__name__}: {str(exc)[:120]}")
                if attempt == args.retries:
                    raise SystemExit(f"Giving up on {dest}. Rerun with --upload-only to continue.")
                time.sleep(5 * attempt)
    print("UPLOAD DONE")


def main() -> None:
    ap = argparse.ArgumentParser(description="Incrementally repack raw R2 parts into hash partitions.")
    ap.add_argument("--bucket", default=default_bucket())                                      # CHANGED
    ap.add_argument("--raw-prefix", default="1mg/raw/", help="Folder in R2 holding the raw parts.")
    ap.add_argument("--out-prefix", default="1mg/partitions", help="Folder in R2 for part_XX.json.")
    ap.add_argument("--images-prefix", default="1mg/images/",                                  # NEW
                    help="Folder in R2 holding the images already uploaded.")
    ap.add_argument("--public-base", default=os.getenv("R2_PUBLIC_BASE_URL", "").strip().rstrip("/"),   # NEW
                    help="Public base URL (for r2_image_url). Default: R2_PUBLIC_BASE_URL from .env.")
    ap.add_argument("--no-merge", action="store_true",
                    help="Do NOT keep the records already in R2: the partitions are replaced by the new records only.")
    ap.add_argument("--no-images", action="store_true",                                        # NEW
                    help="Do not add image_key / r2_image_url to the records.")
    ap.add_argument("--state-key", default="1mg/_state/repartitioned.json",
                    help="R2 key of the state file listing raw objects already processed.")
    ap.add_argument("--total", type=int, default=10, help="Number of partitions (pipeline expects 10).")
    ap.add_argument("--full", action="store_true", help="Ignore the state file and process ALL raw objects.")
    ap.add_argument("--no-state", action="store_true", help="Do not read or write the state file (for tests).")
    ap.add_argument("--limit-parts", type=int, default=None, help="Only read the newest N new raw objects (testing).")
    ap.add_argument("--build-dir", type=Path, default=Path("output/partitions"),
                    help="Local folder where partitions are built and kept.")
    ap.add_argument("--upload-only", action="store_true", help="Skip reading raw; upload files already in --build-dir.")
    ap.add_argument("--skip-upload", action="store_true", help="Build local files only.")
    ap.add_argument("--upload-concurrency", type=int, default=2, help="Parallel chunks per file (lower = safer on slow links).")
    ap.add_argument("--retries", type=int, default=5, help="Upload attempts per file.")
    args = ap.parse_args()

    if not args.bucket:
        raise SystemExit("Missing bucket: set R2_BUCKET_NAME in .env or pass --bucket.")
    if args.total < 1:
        raise SystemExit("--total must be >= 1")
    if args.upload_only and args.skip_upload:
        raise SystemExit("Choose either --upload-only or --skip-upload, not both.")

    use_state = not (args.no_state or args.limit_parts)
    s3 = make_client()
    args.build_dir.mkdir(parents=True, exist_ok=True)

    if not args.upload_only:
        state = {} if (args.full or args.no_state) else load_state(s3, args.bucket, args.state_key)
        if not build_partitions(s3, args, args.build_dir, state):
            print("Nothing new to process. Partitions in R2 were left untouched.")
            return

    if args.skip_upload:
        print("Built locally; run with --upload-only to upload and record the state.")
        return

    upload_partitions(s3, args, args.build_dir)

    if use_state:
        batch_path = args.build_dir / BATCH_FILE
        if batch_path.is_file():
            processed = load_state(s3, args.bucket, args.state_key)
            processed.update(json.loads(batch_path.read_text(encoding="utf-8")))
            save_state(s3, args.bucket, args.state_key, processed)
            print(f"STATE SAVED: {len(processed)} raw objects recorded in {args.state_key}")
        else:
            print("No local batch record found; state file not updated.")
    else:
        print("State file not updated (--no-state or --limit-parts).")


if __name__ == "__main__":
    main()