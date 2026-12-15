import gzip
import json
import os
import re
import argparse
import logging
from collections import deque
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

import boto3
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent / ".env")

logging.basicConfig(filename="upload.log", level=logging.INFO,
                    format="%(asctime)s %(message)s")

ENDPOINT, BUCKET = os.environ["R2_API_ENDPOINT"].rstrip("/").rsplit("/", 1)

s3 = boto3.client(
    service_name="s3",
    endpoint_url=ENDPOINT,
    aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
    region_name="auto",
)

DEFAULT_FILE = "output/1mg_data.json"
MAX_CONSECUTIVE_FAILURES = 5
_decoder = json.JSONDecoder()


def parse_line(line):
    """Return the JSON object(s) on a line; tolerates trailing commas."""
    s, i, out = line.strip(), 0, []
    while i < len(s):
        if s[i] in ", \t":
            i += 1
            continue
        obj, i = _decoder.raw_decode(s, i)
        out.append(obj)
    return out


def existing_batches(prefix):
    """Batch numbers already in R2 (.json or .json.gz)."""
    nums = set()
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=f"{prefix}_part_"):
        for obj in page.get("Contents", []):
            m = re.search(r"_part_(\d+)\.json", obj["Key"])
            if m:
                nums.add(int(m.group(1)))
    return nums


def read_batches(path, batch_size, limit):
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


def process(item):
    """Compress and upload one batch. item = (key, raw_lines). Returns (key, status)."""
    key, lines = item
    try:
        batch = [rec for l in lines for rec in parse_line(l)]
        raw = json.dumps(batch, ensure_ascii=False).encode("utf-8")
        body = gzip.compress(raw, compresslevel=6)
    except Exception as e:
        return key, f"failed: bad json line: {e}"

    uploaded = False
    try:
        s3.put_object(Bucket=BUCKET, Key=key, Body=body,
                      ContentType="application/gzip")
        uploaded = True

        head = s3.head_object(Bucket=BUCKET, Key=key)
        if head["ContentLength"] != len(body):
            raise RuntimeError("size mismatch after upload")
        return key, "ok"

    except Exception as e:
        if uploaded:
            try:
                s3.delete_object(Bucket=BUCKET, Key=key)
            except Exception:
                pass
        return key, f"failed: {e}"


def run(file, limit, workers, batch_size, start_batch):
    path = Path(file)
    if not path.is_file():
        raise SystemExit(f"File not found: {path.resolve()}")

    prefix = f"1mg/raw/{path.stem}"
    already = existing_batches(prefix)
    print(f"{len(already)} batches already in R2")

    stats, done, skipped, fails_in_row = {}, 0, 0, 0
    pending = deque()

    def collect():
        nonlocal done, fails_in_row
        key, status = pending.popleft().result()
        name = status.split(":")[0]
        stats[name] = stats.get(name, 0) + 1
        done += 1
        if status != "ok":
            logging.info(f"{key} {status}")
            fails_in_row += 1
            if stats[name] == 1:
                print(f"FIRST ERROR  {key}  {status}")
            if fails_in_row >= MAX_CONSECUTIVE_FAILURES:
                raise SystemExit(f"Stopping: {fails_in_row} failures in a row. Last: {status}")
        else:
            fails_in_row = 0
        if done % 10 == 0:
            print(done, stats)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for n, lines in read_batches(path, batch_size, limit):
            if n < start_batch or n in already:
                skipped += 1
                continue
            key = f"{prefix}_part_{n:05d}.json.gz"
            pending.append(pool.submit(process, (key, lines)))
            if len(pending) >= workers * 2:      # keep memory bounded
                collect()
        while pending:
            collect()

    stats["skipped"] = skipped
    print("DONE", stats)


def presign(key):
    print(s3.generate_presigned_url(
        "get_object",
        Params={"Bucket": BUCKET, "Key": key},
        ExpiresIn=3600,
    ))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("file", nargs="?", default=DEFAULT_FILE)
    ap.add_argument("--limit", type=int, help="only read the first N records")
    ap.add_argument("--workers", type=int, default=3)
    ap.add_argument("--batch-size", type=int, default=100)
    ap.add_argument("--start-batch", type=int, default=1,
                    help="skip batches before this number")
    ap.add_argument("--presign", metavar="KEY")
    a = ap.parse_args()
    if a.presign:
        presign(a.presign)
    else:
        run(a.file, a.limit, a.workers, a.batch_size, a.start_batch)