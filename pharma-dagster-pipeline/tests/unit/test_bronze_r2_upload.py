"""Unit tests for bronze/r2_upload.py."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import pytest

from bronze.tata_1mg.r2_upload import (
    PostgresLoadError,
    R2PipelineError,
    build_partitions,
    default_repartition_args,
    load_medicines_to_postgres,
    parse_line,
    read_batches,
    read_records,
    upload_data_batches,
)
from tests.conftest import FakeS3Client


def test_parse_line_and_read_batches(tmp_path: Path):
    assert parse_line('{"a": 1},') == [{"a": 1}]
    assert parse_line('{"a": 1}, {"b": 2}') == [{"a": 1}, {"b": 2}]

    data_file = tmp_path / "1mg_data_test.json"
    data_file.write_text(
        '[\n{"medicine_id": "1"},\n{"medicine_id": "2"},\n{"medicine_id": "3"}\n]\n',
        encoding="utf-8",
    )
    batches = list(read_batches(data_file, batch_size=2, limit=None))
    assert len(batches) == 2
    assert batches[0][0] == 1 and len(batches[0][1]) == 2
    assert batches[1][0] == 2 and len(batches[1][1]) == 1

    limited = list(read_batches(data_file, batch_size=2, limit=2))
    assert len(limited) == 1


def test_upload_data_batches_uploads_and_skips_existing(tmp_path: Path, fake_s3: FakeS3Client):
    data_file = tmp_path / "1mg_data_20261222.json"
    data_file.write_text(
        '[\n{"medicine_id": "1mg_drug_1"},\n{"medicine_id": "1mg_drug_2"},\n{"medicine_id": "1mg_drug_3"}\n]\n',
        encoding="utf-8",
    )

    stats1 = upload_data_batches(
        data_file, batch_size=2, workers=1, bucket="test-bucket", s3_client=fake_s3, raw_prefix="1mg/raw"
    )
    assert stats1 == {"ok": 2, "skipped": 0}
    assert "1mg/raw/1mg_data_20261222_part_00001.json.gz" in fake_s3.buckets["test-bucket"]
    assert "1mg/raw/1mg_data_20261222_part_00002.json.gz" in fake_s3.buckets["test-bucket"]

    # Second run skips already-uploaded batches
    stats2 = upload_data_batches(
        data_file, batch_size=2, workers=1, bucket="test-bucket", s3_client=fake_s3, raw_prefix="1mg/raw"
    )
    assert stats2 == {"skipped": 2}


def test_upload_data_batches_missing_file_raises(fake_s3: FakeS3Client):
    with pytest.raises(R2PipelineError):
        upload_data_batches("nonexistent.json", bucket="test-bucket", s3_client=fake_s3)


def test_build_partitions_merges_deduplicates_and_attaches_images(tmp_path: Path, fake_s3: FakeS3Client):
    # Pre-seed an existing partition 1..10 with one record that should be kept and one that gets replaced
    import zlib

    kept_rec = {"medicine_id": "1mg_drug_keep", "source_url": "https://1mg.com/drugs/keep-1", "mrp": "10"}
    replaced_rec_old = {"medicine_id": "1mg_drug_rep", "source_url": "https://1mg.com/drugs/rep-2", "mrp": "50"}
    replaced_rec_new = {
        "medicine_id": "1mg_drug_rep",
        "source_url": "https://1mg.com/drugs/rep-2",
        "source_product_id": "rep",
        "mrp": "55",
    }

    slot_keep = zlib.crc32(kept_rec["source_url"].encode()) % 10 + 1
    slot_rep = zlib.crc32(replaced_rec_old["source_url"].encode()) % 10 + 1

    # Seed existing remote partitions
    by_slot: dict[int, list[dict]] = {i: [] for i in range(1, 11)}
    by_slot[slot_keep].append(kept_rec)
    by_slot[slot_rep].append(replaced_rec_old)
    for i, recs in by_slot.items():
        body = "[\n" + ",\n".join(json.dumps(r) for r in recs) + "\n]\n"
        fake_s3.put_object("test-bucket", f"1mg/partitions/part_{i:02d}.json", body)

    # Seed image in R2 and raw gzipped batch
    fake_s3.put_object("test-bucket", "1mg/images/rep.jpg", b"imgbytes")
    raw_payload = gzip.compress((json.dumps([replaced_rec_new]) + "\n").encode("utf-8"))
    fake_s3.put_object("test-bucket", "1mg/raw/batch_00001.json.gz", raw_payload)

    build_dir = tmp_path / "partitions"
    build_dir.mkdir()
    args = default_repartition_args(
        bucket="test-bucket",
        raw_prefix="1mg/raw/",
        out_prefix="1mg/partitions",
        images_prefix="1mg/images/",
        public_base="https://cdn.example.com",
        build_dir=build_dir,
    )
    assert build_partitions(fake_s3, args, build_dir, state={}) is True

    rep_file = build_dir / f"part_{slot_rep:02d}.json"
    parsed = json.loads(rep_file.read_text(encoding="utf-8"))
    rep_items = [r for r in parsed if r["medicine_id"] == "1mg_drug_rep"]
    assert len(rep_items) == 1
    assert rep_items[0]["mrp"] == "55"
    assert rep_items[0]["image_key"] == "1mg/images/rep.jpg"
    assert rep_items[0]["r2_image_url"] == "https://cdn.example.com/1mg/images/rep.jpg"

    keep_file = build_dir / f"part_{slot_keep:02d}.json"
    keep_parsed = json.loads(keep_file.read_text(encoding="utf-8"))
    assert any(r["medicine_id"] == "1mg_drug_keep" for r in keep_parsed)


def test_read_records_handles_gzip_json_array(fake_s3: FakeS3Client):
    gz = gzip.compress(json.dumps([{"medicine_id": "1"}, {"medicine_id": "2"}]).encode("utf-8"))
    fake_s3.put_object("test-bucket", "1mg/raw/test.json.gz", gz)
    recs = list(read_records(fake_s3, "test-bucket", "1mg/raw/test.json.gz"))
    assert [r["medicine_id"] for r in recs] == ["1", "2"]


def test_load_medicines_to_postgres_dry_run_and_missing_file(tmp_path: Path):
    with pytest.raises(PostgresLoadError):
        load_medicines_to_postgres(tmp_path / "missing.json", dry_run=True)

    f = tmp_path / "data.json"
    f.write_text('[\n{"medicine_id": "1"},\n{"medicineName": "NoID"}\n]\n', encoding="utf-8")
    stats = load_medicines_to_postgres(f, dry_run=True)
    assert stats["read"] == 2
    assert stats["no_id"] == 1
