"""Integration tests for Bronze cycle state backup/restore and R2 partition pipeline."""

from __future__ import annotations

import json
from pathlib import Path

from bronze.tata_1mg.cycle import done_urls, finish_cycle, load_cycle, set_stage, start_cycle
from bronze.tata_1mg.r2_upload import repartition_raw, upload_data_batches
from pharma_pipeline.assets.bronze import (
    _backup_file_to_r2,
    _load_cached_mapped_urls,
    _restore_file_from_r2,
    _seed_db_from_r2_partitions,
)
from pharma_pipeline.sensors import list_r2_shards, plan_shard_runs
from tests.conftest import FakeR2Resource, FakeS3Client


def test_r2_state_backup_restore_and_mapped_urls_fallback(tmp_path: Path, fake_r2: FakeR2Resource, fake_s3: FakeS3Client):
    # 1. Backup local crawl_state.sqlite and cycle_state.json to R2
    cycle = start_cycle(out=tmp_path)
    db_path = tmp_path / "crawl_state.sqlite"
    db_path.write_bytes(b"sqlite-bytes")

    _backup_file_to_r2(db_path, fake_r2, "crawl_state.sqlite")
    _backup_file_to_r2(tmp_path / "cycle_state.json", fake_r2, "cycle_state.json")

    # 2. Restore onto a clean directory
    fresh = tmp_path / "fresh_worker"
    assert _restore_file_from_r2(fresh / "crawl_state.sqlite", fake_r2, "crawl_state.sqlite") is True
    assert _restore_file_from_r2(fresh / "cycle_state.json", fake_r2, "cycle_state.json") is True
    assert _restore_file_from_r2(fresh / "missing.sqlite", fake_r2, "missing.sqlite") is False

    restored_cycle = load_cycle(fresh)
    assert restored_cycle is not None
    assert restored_cycle["cycle_id"] == cycle["cycle_id"]

    # 3. mapped_urls.json fallback to R2 when local file is absent
    fake_s3.put_object(
        "test-bucket",
        fake_r2.mapped_urls_key(),
        json.dumps({"cycle_id": "abc123", "urls": ["https://1mg.com/drugs/a-1"]}),
    )
    urls, cid, source = _load_cached_mapped_urls(fresh, fake_r2)
    assert urls == ["https://1mg.com/drugs/a-1"]
    assert cid == "abc123"
    assert source == "s3://test-bucket/1mg/mapped_urls.json"


def test_end_to_end_bronze_raw_to_partitions_and_sensor_trigger(
    tmp_path: Path, fake_r2: FakeR2Resource, fake_s3: FakeS3Client, monkeypatch
):
    monkeypatch.setenv("PHARMA_OUTPUT_DIR", str(tmp_path))

    # 1. Start cycle and produce a crawled data file
    cycle = start_cycle(out=tmp_path)
    data_file = Path(cycle["data_file"])
    records = [
        {
            "medicine_id": f"1mg_drug_{i}",
            "source_product_id": str(i),
            "source_url": f"https://www.1mg.com/drugs/med-{i}-{i}",
            "medicineName": f"Medicine {i}",
        }
        for i in range(1, 25)
    ]
    data_file.write_text("[\n" + ",\n".join(json.dumps(r) for r in records) + "\n]\n", encoding="utf-8")

    # 2. Upload gzipped raw batches to R2
    raw_stats = upload_data_batches(
        data_file, batch_size=10, workers=1, bucket="test-bucket", s3_client=fake_s3, raw_prefix="1mg/raw"
    )
    assert raw_stats["ok"] == 3

    # 3. Upload one image and repartition raw -> part_01..part_10.json
    fake_s3.put_object("test-bucket", "1mg/images/1.jpg", b"jpeg-bytes")
    uploaded = repartition_raw(
        bucket="test-bucket",
        raw_prefix="1mg/raw/",
        out_prefix="1mg/partitions",
        images_prefix="1mg/images/",
        public_base="https://cdn.example.com",
        state_key="1mg/_state/repartitioned.json",
        build_dir=tmp_path / "partitions",
        s3_client=fake_s3,
    )
    assert uploaded is True
    set_stage("partitions", out=tmp_path, uploaded=True)
    finished = finish_cycle(tmp_path)
    assert finished["status"] == "finished"

    # 4. Seed a fresh SQLite DB from the R2 partitions
    rebuilt_db = tmp_path / "rebuilt_state.sqlite"
    seeded = _seed_db_from_r2_partitions(rebuilt_db, fake_r2)
    assert seeded == 24
    assert len(done_urls(rebuilt_db)) == 24

    # 5. Verify r2_shards_sensor planning picks up the new partitions
    current, ignored = list_r2_shards(fake_s3, "test-bucket", ("1mg/partitions/",))
    assert ignored == []
    assert len(current) == 10
    requests, _, _ = plan_shard_runs(
        current,
        loaded=lambda _pk: None,
        in_flight=lambda _pk: False,
        cursor={},
        now=1000.0,
    )
    assert len(requests) == 10
