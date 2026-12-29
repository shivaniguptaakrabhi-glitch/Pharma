"""Unit tests for bronze/cycle.py (cycle state & SQLite crawl progress)."""

from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path

from bronze.tata_1mg.cycle import (
    add_pending_file,
    count_new_urls,
    done_urls,
    ensure_cycle,
    ensure_state_db,
    finish_cycle,
    load_cycle,
    mark_all_stale,
    pending_files,
    recently_dead_urls,
    repair_json_array,
    seed_state_from_files,
    seed_state_from_urls,
    set_stage,
    start_cycle,
)


def test_start_and_finish_cycle_lifecycle(tmp_path: Path):
    c1 = start_cycle(full_refresh=False, out=tmp_path)
    assert c1["status"] == "running"
    assert c1["pending_files"] == []
    assert c1["data_file"].startswith(str(tmp_path / "1mg_data_"))

    f1 = Path(c1["data_file"])
    f1.write_text('[{"medicine_id": "1"}]\n', encoding="utf-8")
    add_pending_file(f1, out=tmp_path)
    add_pending_file(f1, out=tmp_path)  # deduplicates
    assert pending_files(tmp_path) == [str(f1)]

    set_stage("crawl", out=tmp_path, records=1, complete=True)
    finished = finish_cycle(tmp_path)
    assert finished["status"] == "finished"
    assert finished["pending_files"] == []
    assert finished["last_finished_at"] is not None

    loaded = load_cycle(tmp_path)
    assert loaded is not None and loaded["status"] == "finished"


def test_start_cycle_carries_interrupted_pending_files_only(tmp_path: Path):
    c1 = start_cycle(out=tmp_path)
    f1 = Path(c1["data_file"])
    f1.write_text('[{"medicine_id": "1"}]\n', encoding="utf-8")
    add_pending_file(f1, out=tmp_path)

    missing = tmp_path / "1mg_data_deleted.json"
    missing.write_text("[]", encoding="utf-8")
    add_pending_file(missing, out=tmp_path)
    missing.unlink()

    c2 = start_cycle(out=tmp_path)
    assert c2["pending_files"] == [str(f1)]
    assert c2["data_file"] != str(f1)


def test_ensure_cycle_reuses_running_or_starts_new(tmp_path: Path):
    c1 = ensure_cycle(tmp_path)
    c2 = ensure_cycle(tmp_path)
    assert c1["cycle_id"] == c2["cycle_id"]

    finish_cycle(tmp_path)
    c3 = ensure_cycle(tmp_path)
    assert c3["status"] == "running"


def test_sqlite_state_seeding_and_queries(tmp_path: Path):
    db = tmp_path / "crawl_state.sqlite"
    inserted = seed_state_from_urls(db, ["https://1mg.com/drugs/a-1", "https://1mg.com/drugs/b-2", ""])
    assert inserted == 2
    assert done_urls(db) == {"https://1mg.com/drugs/a-1", "https://1mg.com/drugs/b-2"}

    # Add a recent 404 and an old 404
    conn = sqlite3.connect(db)
    now = time.time()
    conn.execute("INSERT INTO crawl_status VALUES (?, ?, ?, ?)", ("https://1mg.com/drugs/dead-recent", "not_found", 404, now - 3600))
    conn.execute("INSERT INTO crawl_status VALUES (?, ?, ?, ?)", ("https://1mg.com/drugs/dead-old", "not_found", 404, now - 40 * 86400))
    conn.commit()
    conn.close()

    dead = recently_dead_urls(db, days=30)
    assert dead == {"https://1mg.com/drugs/dead-recent"}

    all_urls = [
        "https://1mg.com/drugs/a-1",
        "https://1mg.com/drugs/dead-recent",
        "https://1mg.com/drugs/dead-old",
        "https://1mg.com/drugs/new-one",
    ]
    assert count_new_urls(all_urls, db, skip_dead_days=30) == 2

    marked = mark_all_stale(db)
    assert marked == 2
    assert done_urls(db) == set()


def test_ensure_state_db_seeds_from_existing_json_files(tmp_path: Path):
    data_file = tmp_path / "1mg_data_20261201.json"
    data_file.write_text(
        '[\n{"source_url": "https://1mg.com/drugs/x-1"},\n{"source_url": "https://1mg.com/drugs/y-2"}\n]\n',
        encoding="utf-8",
    )
    db, seeded = ensure_state_db(tmp_path)
    assert seeded == 2
    assert done_urls(db) == {"https://1mg.com/drugs/x-1", "https://1mg.com/drugs/y-2"}

    # Second call does not re-seed
    _, seeded_again = ensure_state_db(tmp_path)
    assert seeded_again == 0


def test_seed_state_from_files_ignores_malformed_lines(tmp_path: Path):
    bad_file = tmp_path / "1mg_data.json"
    bad_file.write_text('[\n{"source_url": "https://1mg.com/drugs/ok-1"},\n{broken json\n]\n', encoding="utf-8")
    db = tmp_path / "state.sqlite"
    assert seed_state_from_files(db, [bad_file]) == 1


def test_repair_json_array_closes_truncated_file(tmp_path: Path):
    p = tmp_path / "cut.json"
    p.write_text('[\n{"medicine_id": "1"},\n{"medicine_id": "2"', encoding="utf-8")

    assert repair_json_array(p) is True
    data = json.loads(p.read_text(encoding="utf-8"))
    assert data == [{"medicine_id": "1"}]

    # Already closed file returns False
    assert repair_json_array(p) is False

def test_start_cycle_carries_interrupted_data_file_without_pending_entry(tmp_path: Path):
    c1 = start_cycle(out=tmp_path)
    f1 = Path(c1["data_file"])
    f1.write_text('[{"medicine_id": "1"}]\n', encoding="utf-8")  # written, but not added to pending_files yet

    c2 = start_cycle(out=tmp_path)
    assert c2["pending_files"] == [str(f1)]