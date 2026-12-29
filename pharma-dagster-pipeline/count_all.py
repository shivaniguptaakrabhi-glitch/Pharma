"""Counts of everything in the pipeline, side by side. READ-ONLY.   Run from the project root:

    python count_all.py            quick (a minute or two)
    python count_all.py --deep     also counts the records inside the 10 R2 partitions (downloads a few GB)
"""

import json
import os
import re
import sqlite3
import sys
from collections import Counter
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

OUT = Path(os.getenv("PHARMA_OUTPUT_DIR", "output"))
PREFIX = (os.getenv("R2_PREFIX") or "1mg").strip().strip("/")
DEEP = "--deep" in sys.argv


def section(title: str) -> None:
    print(f"\n=== {title}")


# ---------------------------------------------------------------- 1. crawled on this PC
section("1. Crawled on this PC")
db = OUT / "crawl_state.sqlite"
if db.is_file():
    conn = sqlite3.connect(db)
    counts = dict(conn.execute("SELECT status, count(*) FROM crawl_status GROUP BY status"))
    conn.close()
    print(f"  progress file {db}: " + ", ".join(f"{k}={v:,}" for k, v in sorted(counts.items())))
else:
    print(f"  no progress file at {db}")
for f in sorted(OUT.glob("1mg_data*.json")):
    n = 0
    with f.open(encoding="utf-8-sig") as fp:
        for line in fp:
            if line.lstrip().startswith("{"):
                n += 1
    print(f"  data file {f.name}: {n:,} records ({f.stat().st_size / 1e6:,.0f} MB)")
images_dir = OUT / "images"
n_local = sum(1 for p in images_dir.iterdir() if p.is_file()) if images_dir.is_dir() else 0
print(f"  images downloaded in {images_dir}: {n_local:,}")

# ---------------------------------------------------------------- 2. R2
section("2. Uploaded to R2")
try:
    from bronze.tata_1mg.r2_upload import default_bucket, get_s3_client

    bucket, s3 = default_bucket(), get_s3_client()

    def keys(sub: str):
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=f"{PREFIX}/{sub}/"):
            yield from page.get("Contents", [])

    groups: Counter = Counter()
    for o in keys("raw"):
        m = re.match(r"^(.*)_part_\d+\.json(\.gz)?$", Path(o["Key"]).name)
        if m:
            groups[m.group(1)] += 1
    for name, n in sorted(groups.items()):
        print(f"  raw {name}: {n:,} batches (about {n * 100:,} records)")
    print(f"  images in {PREFIX}/images/: {sum(1 for _ in keys('images')):,}")
    parts = sorted(keys("partitions"), key=lambda o: o["Key"])
    print(f"  partition files: {len(parts)} ({sum(o['Size'] for o in parts) / 1e9:.2f} GB)")
    if DEEP:
        ids, total, with_img = set(), 0, 0
        for o in parts:
            body = s3.get_object(Bucket=bucket, Key=o["Key"])["Body"]
            for raw in body.iter_lines():
                line = raw.decode("utf-8-sig").strip().rstrip(",").strip()
                if line.startswith("{"):
                    rec = json.loads(line)
                    total += 1
                    ids.add(rec.get("medicine_id"))
                    with_img += bool(rec.get("image_key"))
        print(f"  partitions: {total:,} records, {len(ids):,} unique medicine_id, {with_img:,} with image_key")
except Exception as exc:  # noqa: BLE001
    print(f"  R2 check failed: {type(exc).__name__}: {str(exc)[:120]}")

# ---------------------------------------------------------------- 3. Postgres
section("3. In Postgres")
try:
    import psycopg2

    if os.getenv("PG_HOST"):
        conn = psycopg2.connect(host=os.environ["PG_HOST"], port=os.environ.get("PG_PORT", "5432"),
                                dbname=os.environ["PG_NAME"], user=os.environ["PG_USER"], password=os.environ["PG_PASSWORD"])
    else:
        conn = psycopg2.connect(os.environ["DATABASE_URL"])
    conn.autocommit = True
    queries = [
        ("public.medicines (your upload)", "SELECT count(*), count(image_key) FROM public.medicines", "with image_key"),
        ("pharma.medicines (Silver)", "SELECT count(*), count(image_s3_key) FROM pharma.medicines", "with image_s3_key"),
        ("gold.medicines (Gold)", "SELECT count(*), count(image_s3_key) FROM gold.medicines", "with image_s3_key"),
    ]
    for label, sql, img_label in queries:
        try:
            with conn.cursor() as cur:
                cur.execute(sql)
                total, with_img = cur.fetchone()
            print(f"  {label}: {total:,} products, {with_img:,} {img_label}")
        except Exception as exc:  # noqa: BLE001
            print(f"  {label}: not available ({str(exc).splitlines()[0][:70]})")
    conn.close()
except Exception as exc:  # noqa: BLE001
    print(f"  Postgres check failed: {type(exc).__name__}: {str(exc)[:120]}")