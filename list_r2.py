import os
import argparse
from pathlib import Path

import boto3
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent / ".env")

FULL_ENDPOINT = os.environ["R2_API_ENDPOINT"]
ENDPOINT, BUCKET = FULL_ENDPOINT.rstrip("/").rsplit("/", 1)

s3 = boto3.client(
    service_name="s3",
    endpoint_url=ENDPOINT,
    aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
    region_name="auto",
)


def objects(prefix):
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            yield obj


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--prefix", default="1mg/images/")
    ap.add_argument("--show", type=int, metavar="N")
    ap.add_argument("--find", metavar="TEXT")
    ap.add_argument("--view", metavar="KEY")
    a = ap.parse_args()

    if a.view:
        print(s3.generate_presigned_url(
            "get_object", Params={"Bucket": BUCKET, "Key": a.view}, ExpiresIn=3600))
        return

    count, total = 0, 0
    shown = 0
    for obj in objects(a.prefix):
        count += 1
        total += obj["Size"]
        if a.find and a.find in obj["Key"]:
            print(f'{obj["Key"]}  {obj["Size"]} bytes')
        elif a.show and shown < a.show:
            print(f'{obj["Key"]}  {obj["Size"]} bytes')
            shown += 1

    print(f"\nBucket: {BUCKET}")
    print(f"Prefix: {a.prefix}")
    print(f"Objects: {count}")
    print(f"Total size: {total / (1024 * 1024):.1f} MB")


if __name__ == "__main__":
    main()