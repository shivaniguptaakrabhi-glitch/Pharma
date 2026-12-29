"""Find out why Silver has no images. Run from the project root:  python check_images.py

Looks at the 4 places an image can be lost:
  1. the images in R2            (<prefix>/images/)
  2. the images recorded in Postgres  (public.medicines.image_key)
  3. the partition files in R2   (do the records carry image_key? does that file exist in R2?)
  4. Silver                      (pharma.medicines.image_s3_key)
Nothing is changed or uploaded; it only reads.
"""

import json
import os

from dotenv import load_dotenv

load_dotenv()

from bronze.tata_1mg.r2_upload import default_bucket, get_s3_client, list_existing_keys  # noqa: E402

SAMPLE_RECORDS = 3000

bucket, prefix = default_bucket(), (os.getenv("R2_PREFIX") or "1mg").strip().strip("/")
s3 = get_s3_client()
print(f"bucket={bucket}  prefix={prefix}\n")

# 1. images in R2
image_keys = list_existing_keys(s3, bucket, f"{prefix}/images")
print(f"1. Images in R2 under {prefix}/images/: {len(image_keys)}")
for k in sorted(image_keys)[:3]:
    print("     e.g.", k)

# 2. images recorded in Postgres by the image step
pg_with_key = None
try:
    import psycopg2

    if os.getenv("PG_HOST"):
        conn = psycopg2.connect(host=os.environ["PG_HOST"], port=os.environ.get("PG_PORT", "5432"),
                                dbname=os.environ["PG_NAME"], user=os.environ["PG_USER"], password=os.environ["PG_PASSWORD"])
    else:
        conn = psycopg2.connect(os.environ["DATABASE_URL"])
    with conn, conn.cursor() as cur:
        cur.execute("SELECT count(*), count(image_key), count(*) FILTER (WHERE raw_data->>'local_image_path' IS NOT NULL) FROM public.medicines")
        total, pg_with_key, with_local = cur.fetchone()
        print(f"2. public.medicines: {total} rows, {pg_with_key} with image_key (image step done), {with_local} with a local image path")
        cur.execute("SELECT count(*), count(image_s3_key) FROM pharma.medicines")
        s_total, s_with = cur.fetchone()
        print(f"4. pharma.medicines (Silver): {s_total} rows, {s_with} with image_s3_key")
    conn.close()
except Exception as exc:  # noqa: BLE001
    print(f"2./4. Postgres check skipped: {type(exc).__name__}: {str(exc)[:150]}")

# 3. partition files in R2
print("\n3. Partition files in R2:")
with_key = key_exists = records = 0
body = s3.get_object(Bucket=bucket, Key=f"{prefix}/partitions/part_01.json")["Body"]
for raw_line in body.iter_lines():
    line = raw_line.decode("utf-8-sig").strip().rstrip(",").strip()
    if not line.startswith("{"):
        continue
    rec = json.loads(line)
    records += 1
    k = rec.get("image_key")
    if k:
        with_key += 1
        key_exists += k in image_keys
    if records >= SAMPLE_RECORDS:
        break
body.close()
print(f"   part_01.json, first {records} records: {with_key} carry image_key, {key_exists} of those exist in R2")

print("\nVerdict:")
if not image_keys:
    print(" -> There are NO images in R2. Run the image step first:  python -m bronze.r2_upload images --limit 20")
elif with_key == 0:
    print(" -> Images exist in R2, but the partition files were built before them (no image_key on the records).")
    print("    Rebuild the partitions:  python -m bronze.r2_upload repartition --full")
elif key_exists < with_key:
    print(" -> Records carry an image_key that is not in R2 (different folder or file name). Check R2_PREFIX and the image names.")
else:
    print(" -> Images and partitions are fine. Silver did not use them: make sure silver/normalize.py is the patched version,")
    print("    then re-run the Silver partitions (Assets -> silver_postgres_medicines -> Materialize, select all partitions).")