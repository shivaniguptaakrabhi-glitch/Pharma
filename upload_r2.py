import os
import argparse
import logging
import mimetypes
import threading
from pathlib import Path, PureWindowsPath
from concurrent.futures import ThreadPoolExecutor, as_completed
import boto3
import psycopg2
from dotenv import load_dotenv
import requests
from botocore.config import Config
import time 
import hashlib

load_dotenv(Path(__file__).resolve().parent / ".env")

FULL_ENDPOINT = os.environ["R2_API_ENDPOINT"]   
ENDPOINT, BUCKET = FULL_ENDPOINT.rstrip("/").rsplit("/", 1)
DB = dict(
    host=os.environ["PG_HOST"],
    port=os.environ.get("PG_PORT", "5432"),
    dbname=os.environ["PG_NAME"],
    user=os.environ["PG_USER"],
    password=os.environ["PG_PASSWORD"],
)
PROJECT_ROOT = Path(os.environ.get("PROJECT_ROOT", "."))  

logging.basicConfig(filename="backfill.log", level=logging.INFO,
                    format="%(asctime)s %(message)s")

SQL = """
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

tl = threading.local()

def get_conn():
    if not hasattr(tl, "conn") or tl.conn.closed:
        tl.conn = psycopg2.connect(**DB)
    return tl.conn

def make_s3(workers=3):
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
        region_name="auto",
        config=Config(signature_version="s3v4",
                      retries={"max_attempts": 3, "mode": "standard"},
                      connect_timeout=15,
                      read_timeout=120,
                      max_pool_connections=workers + 4),
    )


def get_image_bytes(local_path, url):
    """Local file first, then the 1mg URL. Returns (bytes, ext, content_type) or None."""
    if local_path:
        rel = Path(*PureWindowsPath(local_path).parts)   
        f = PROJECT_ROOT / rel
        if f.is_file() and f.stat().st_size > 0:
            ct = mimetypes.guess_type(f.name)[0] or "image/jpeg"
            return f.read_bytes(), f.suffix.lower(), ct

    if url and url.startswith("http") and "r2.cloudflarestorage.com" not in url:
        r = with_retry(lambda: requests.get(url, timeout=(10, 40)), tries=2)
        ct = r.headers.get("Content-Type", "").split(";")[0]
        if r.ok and r.content and ct.startswith("image/"):
            ext = mimetypes.guess_extension(ct) or ".jpg"
            if ext == ".jpe":
                ext = ".jpg"
            return r.content, ext, ct
    return None

def with_retry(fn, tries=5):
    """Retry a flaky network call with growing waits (1s, 2s, 4s, 8s)."""
    for n in range(tries):
        try:
            return fn()
        except Exception:
            if n == tries - 1:
                raise
            time.sleep(2 ** n)

def process(s3, row):
    medicine_id, src_id, local_path, url = row

    try:
        got = get_image_bytes(local_path, url)
    except Exception as e:
        return medicine_id, f"download_failed: {e}"
    if not got:
        return medicine_id, "no_image_found"

    body, ext, ct = got
    key = f"1mg/images/{src_id}{ext}"
    resp = with_retry(lambda: s3.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType=ct), tries=4)
    uploaded = True
    etag = resp.get("ETag", "").strip('"')
    if etag and etag != hashlib.md5(body).hexdigest():
        raise RuntimeError("upload checksum mismatch")
    try:
        with_retry(lambda: s3.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType=ct))
        uploaded = True
        with_retry(lambda: s3.head_object(Bucket=BUCKET, Key=key))  

        conn = get_conn()
        with conn:                                      
            with conn.cursor() as cur:
                cur.execute("UPDATE medicines SET image_key = %s WHERE medicine_id = %s",
                            (key, medicine_id))
        return medicine_id, "ok"
    except Exception as e:
        if uploaded:                                     
            try:
                s3.delete_object(Bucket=BUCKET, Key=key)
            except Exception:
                pass
        return medicine_id, f"failed: {e}"

def run_backfill(limit, workers):
    sql = SQL + (f" LIMIT {int(limit)}" if limit else "")
    conn = psycopg2.connect(**DB)
    cur = conn.cursor()
    cur.execute(sql)
    rows = cur.fetchall()
    conn.close()
    print(f"{len(rows)} rows to process")
    s3 = make_s3(workers)
    stats = {}
    with ThreadPoolExecutor(workers) as ex:
        futures = [ex.submit(process, s3, r) for r in rows]
        for i, fut in enumerate(as_completed(futures), 1):
            mid, status = fut.result()
            name = status.split(":")[0]
            stats[name] = stats.get(name, 0) + 1
            if status != "ok":
                logging.info(f"{mid} {status}")
            if i % 50 == 0:
                print(i, stats)
    print("DONE", stats)
    
def presign(key):
    s3 = make_s3()
    print(s3.generate_presigned_url("get_object",
          Params={"Bucket": BUCKET, "Key": key}, ExpiresIn=600))

def fill_urls(base):
    """Run once a public base URL exists: product_image_url = base + '/' + image_key."""
    base = base.rstrip("/")
    conn = psycopg2.connect(**DB)
    with conn:
        with conn.cursor() as cur:
            cur.execute("""UPDATE medicines
                           SET product_image_url = %s || '/' || image_key
                           WHERE image_key IS NOT NULL""", (base,))
            print("updated rows:", cur.rowcount)
    conn.close()

def cleanup_old():
    s3 = make_s3()
    conn = psycopg2.connect(**DB)
    with conn:
        with conn.cursor() as cur:
            cur.execute("SELECT medicine_id, image_key FROM medicines "
                        "WHERE image_key LIKE 'medicines/%'")
            rows = cur.fetchall()
            for mid, key in rows:
                s3.delete_object(Bucket=BUCKET, Key=key)
                cur.execute("UPDATE medicines SET image_key = NULL WHERE medicine_id = %s", (mid,))
            print("cleaned rows:", len(rows))
    conn.close()

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int)
    ap.add_argument("--workers", type=int, default=3)
    ap.add_argument("--presign", metavar="IMAGE_KEY")
    ap.add_argument("--fill-urls", metavar="PUBLIC_BASE_URL")
    ap.add_argument("--cleanup-old", action="store_true")
    a = ap.parse_args()

    if a.cleanup_old:
        cleanup_old()
    elif a.presign:
        presign(a.presign)
    elif a.fill_urls:
        fill_urls(a.fill_urls)
    else:
        run_backfill(a.limit, a.workers)