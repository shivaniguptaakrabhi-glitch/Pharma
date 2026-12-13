"""Tests for opt-in --save-html raw gzip storage, R2 <prefix>/raw/ upload, and bronze.reparse."""

from __future__ import annotations

import asyncio
import gzip
import json
from pathlib import Path

import boto3
import httpx
from moto import mock_aws

from bronze.crawler import fetch_and_extract
from bronze.r2_upload import upload_raw_html_to_s3
from bronze.reparse import reparse_from_r2, reparse_local_dir

FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures"


def test_save_html_opt_in_upload_raw_and_reparse_roundtrip(monkeypatch, tmp_path):
    html_dolo = (FIXTURES_DIR / "dolo_650.html").read_text(encoding="utf-8")
    url_dolo = "https://www.1mg.com/drugs/dolo-650-tablet-74467"

    transport = httpx.MockTransport(lambda req: httpx.Response(200, text=html_dolo))

    async def _crawl():
        async with httpx.AsyncClient(transport=transport) as client:
            # Default (html_dir=None) saves nothing
            _, status0, _, rec0 = await fetch_and_extract(client, url_dolo, retries=1)
            assert status0 == "ok" and rec0 is not None
            assert not (tmp_path / "raw_default").exists()

            # Opt-in html_dir saves gzipped HTML keyed by medicine_id
            raw_dir = tmp_path / "raw"
            _, status1, _, rec1 = await fetch_and_extract(client, url_dolo, retries=1, html_dir=raw_dir)
            assert status1 == "ok" and rec1 is not None
            return raw_dir, rec1

    raw_dir, orig_rec = asyncio.run(_crawl())
    gz_file = raw_dir / "1mg_drug_74467.html.gz"
    assert gz_file.exists()
    with gzip.open(gz_file, "rb") as gz:
        assert "Dolo 650" in gz.read().decode("utf-8")

    # Local reparse rebuilds identical core fields from .html.gz
    local_out = tmp_path / "reparsed_local.json"
    local_stats = reparse_local_dir(raw_dir, local_out)
    assert local_stats["processed"] == 1
    assert local_stats["rebuilt"] == 1
    rebuilt_local = json.loads(local_out.read_text(encoding="utf-8"))
    assert len(rebuilt_local) == 1
    assert rebuilt_local[0]["medicine_id"] == orig_rec["medicine_id"]
    assert rebuilt_local[0]["overdose_information"] == orig_rec["overdose_information"]

    # R2 <prefix>/raw/ upload + remote reparse via moto
    monkeypatch.setenv("R2_ACCOUNT_ID", "")
    monkeypatch.setenv("R2_ENDPOINT_URL", "")
    monkeypatch.setenv("S3_ENDPOINT_URL", "")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")

    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="pharma-raw-bucket")

        uploaded_first = upload_raw_html_to_s3(raw_dir, bucket="pharma-raw-bucket", prefix="tata-1mg/raw")
        uploaded_second = upload_raw_html_to_s3(raw_dir, bucket="pharma-raw-bucket", prefix="tata-1mg/raw")
        assert uploaded_first == 1
        assert uploaded_second == 0

        objs = s3.list_objects_v2(Bucket="pharma-raw-bucket", Prefix="tata-1mg/raw/")
        assert [o["Key"] for o in objs["Contents"]] == ["tata-1mg/raw/1mg_drug_74467.html.gz"]

        r2_out = tmp_path / "reparsed_r2.json"
        r2_stats = reparse_from_r2("pharma-raw-bucket", "tata-1mg", r2_out)
        assert r2_stats == {"processed": 1, "rebuilt": 1, "skipped": 0, "output": str(r2_out)}
        rebuilt_r2 = json.loads(r2_out.read_text(encoding="utf-8"))
        assert rebuilt_r2[0]["medicine_id"] == "1mg_drug_74467"
        assert rebuilt_r2[0]["country_of_origin"] == "India"
