
import os
import argparse
from pathlib import Path

import boto3
import psycopg2
from dotenv import load_dotenv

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
PREFIX = "1mg/images/"

s3 = boto3.client(
    service_name="s3",
    endpoint_url=ENDPOINT,
    aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
    region_name="auto",
)


def r2_keys():
    keys = set()
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=PREFIX):
        for obj in page.get("Contents", []):
            keys.add(obj["Key"])
    return keys


def db_rows():
    conn = psycopg2.connect(**DB)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT medicine_id, image_key FROM medicines "
                        "WHERE image_key IS NOT NULL")
            return cur.fetchall()
    finally:
        conn.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--fix", action="store_true",
                    help="clear image_key of broken links so they get re-uploaded")
    a = ap.parse_args()

    print("Listing R2 objects ...")
    in_r2 = r2_keys()
    print("Reading Postgres ...")
    rows = db_rows()
    in_db = {k for _, k in rows}

    broken = [(m, k) for m, k in rows if k not in in_r2]
    orphans = sorted(in_r2 - in_db)

    print()
    print(f"Objects in R2 under {PREFIX}:        {len(in_r2)}")
    print(f"Rows with image_key in Postgres:    {len(rows)}")
    print(f"Linked correctly (in both):         {len(in_db & in_r2)}")
    print(f"Broken links (DB -> missing file):  {len(broken)}")
    print(f"Orphan files (R2, no DB record):    {len(orphans)}")

    with open("audit_broken_links.txt", "w", encoding="utf-8") as f:
        f.writelines(f"{m}\t{k}\n" for m, k in broken)
    with open("audit_orphan_files.txt", "w", encoding="utf-8") as f:
        f.writelines(f"{k}\n" for k in orphans)
    print("Details saved to audit_broken_links.txt and audit_orphan_files.txt")

    if a.fix and broken:
        conn = psycopg2.connect(**DB)
        try:
            with conn:
                with conn.cursor() as cur:
                    for m, k in broken:
                        cur.execute("UPDATE medicines SET image_key = NULL "
                                    "WHERE medicine_id = %s AND image_key = %s", (m, k))
            print(f"Fixed: cleared image_key on {len(broken)} broken rows. "
                  "Run the upload script again to re-upload them.")
        finally:
            conn.close()


if __name__ == "__main__":
    main()