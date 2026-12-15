import io
import os
import argparse
import mimetypes
from pathlib import Path, PureWindowsPath
from concurrent.futures import ThreadPoolExecutor
import logging
import boto3
import psycopg2
import requests
from dotenv import load_dotenv
load_dotenv()

logging.basicConfig(filename="backfill.log", level=logging.INFO,
    format="%(asctime)s %(message)s")
FULL_ENDPOINT = os.environ["R2_API_ENDPOINT"]
ENDPOINT, BUCKET = FULL_ENDPOINT.rstrip("/").rsplit("/", 1)
PUBLIC_BASE = os.environ["R2_PUBLIC_BASE_URL"].rstrip("/")

DB = dict(
    host=os.environ["PG_HOST"],
    port=os.environ.get("PG_PORT", "5432"),
    dbname=os.environ["PG_NAME"],
    user=os.environ["PG_USER"],
    password=os.environ["PG_PASSWORD"],
)
PROJECT_ROOT = Path(os.environ.get("PROJECT_ROOT", "."))

s3 = boto3.client(
    service_name="s3",
    endpoint_url=ENDPOINT,
    aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
    region_name="auto",
)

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
def get_image(local_path, url):
    """Return (bytes, extension, content_type) from the local file, else from the 1mg URL."""
    if local_path:
        rel = Path(*PureWindowsPath(local_path).parts)   
        f = PROJECT_ROOT / rel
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


def process(row):
    medicine_id, src_id, local_path, url = row
    try:
        got = get_image(local_path, url)
    except Exception as e:
        return medicine_id, f"download_failed: {e}"
    if not got:
        return medicine_id, "no_image_found"

    body, ext, content_type = got
    key = f"1mg/images/{src_id}{ext}"          # folder structure inside the bucket
    uploaded = False
    try:
        s3.upload_fileobj(io.BytesIO(body), BUCKET, key,
                          ExtraArgs={"ContentType": content_type})
        uploaded = True

        head = s3.head_object(Bucket=BUCKET, Key=key)
        if head["ContentLength"] != len(body):
            raise RuntimeError("size mismatch after upload")

        conn = psycopg2.connect(**DB)
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "UPDATE medicines SET image_key = %s, r2_image_url = %s" 
                        "WHERE medicine_id = %s",
                        (key, f"{PUBLIC_BASE}/{key}",medicine_id),
                    )
                    if cur.rowcount != 1:
                        raise RuntimeError("DB row not updated")
        finally:
            conn.close()
        return medicine_id, "ok"

    except Exception as e:
    
        if uploaded:
            try:
                s3.delete_object(Bucket=BUCKET, Key=key)
            except Exception:
                pass
        return medicine_id, f"failed: {e}"

def run(limit, workers):
    sql = SQL + (f" LIMIT {int(limit)}" if limit else "")
    conn = psycopg2.connect(**DB)
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            rows = cur.fetchall()
    finally:
        conn.close()
    print(f"{len(rows)} rows to process")

    stats = {}
   
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for i, (mid, status) in enumerate(pool.map(process, rows), 1):
            name = status.split(":")[0]
            stats[name] = stats.get(name, 0) + 1
            if status != "ok":
                logging.info(f"{mid} {status}")
            if i % 100 == 0:
                print(i, stats)
    print("DONE", stats)

def presign(key):
    print(s3.generate_presigned_url(
        "get_object",
        Params={"Bucket": BUCKET, "Key": key},
        ExpiresIn=3600,
    ))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int)
    ap.add_argument("--workers", type=int, default=3)
    ap.add_argument("--presign", metavar="IMAGE_KEY")
    a = ap.parse_args()
    if a.presign:
        presign(a.presign)
    else:
        run(a.limit, a.workers)