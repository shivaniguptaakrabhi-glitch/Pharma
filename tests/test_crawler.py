"""Crawler unit tests using httpx.MockTransport (no network calls)."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from pathlib import Path

import httpx

from bronze.crawler import (
    CombinedWriter,
    fetch_and_extract,
    filter_pending_urls,
    init_state_db,
)

FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures"


def test_filter_pending_urls_skips_ok_and_applies_limit(tmp_path):
    db_path = tmp_path / "crawl_state.sqlite"
    conn = init_state_db(db_path)
    try:
        conn.execute(
            "INSERT INTO crawl_status (url, status, http_status, updated_at) VALUES (?, ?, ?, ?)",
            ("https://www.1mg.com/drugs/a-1", "ok", 200, 1.0),
        )
        conn.execute(
            "INSERT INTO crawl_status (url, status, http_status, updated_at) VALUES (?, ?, ?, ?)",
            ("https://www.1mg.com/drugs/b-2", "failed", 429, 1.0),
        )
        conn.commit()

        urls = [
            "https://www.1mg.com/drugs/a-1",
            "https://www.1mg.com/drugs/b-2",
            "https://www.1mg.com/drugs/c-3",
            "https://www.1mg.com/drugs/d-4",
        ]
        pending_all = filter_pending_urls(urls, conn, limit=None)
        assert pending_all == [
            "https://www.1mg.com/drugs/b-2",
            "https://www.1mg.com/drugs/c-3",
            "https://www.1mg.com/drugs/d-4",
        ]
        pending_limited = filter_pending_urls(urls, conn, limit=2)
        assert pending_limited == [
            "https://www.1mg.com/drugs/b-2",
            "https://www.1mg.com/drugs/c-3",
        ]
    finally:
        conn.close()


def test_combined_writer_resumes_json_array_after_clean_close(tmp_path):
    out_path = tmp_path / "medicines.json"

    w1 = CombinedWriter(out_path, fmt="json")
    w1.write({"medicine_id": "1mg_1", "medicineName": "First"})
    w1.write({"medicine_id": "1mg_2", "medicineName": "Second"})
    w1.close()

    w2 = CombinedWriter(out_path, fmt="json")
    w2.write({"medicine_id": "1mg_3", "medicineName": "Third"})
    w2.close()

    parsed = json.loads(out_path.read_text(encoding="utf-8"))
    assert parsed == [
        {"medicine_id": "1mg_1", "medicineName": "First"},
        {"medicine_id": "1mg_2", "medicineName": "Second"},
        {"medicine_id": "1mg_3", "medicineName": "Third"},
    ]


def test_fetch_and_extract_404_429_and_captcha_with_mock_transport(monkeypatch):
    dolo_html = (FIXTURES_DIR / "dolo_650.html").read_text(encoding="utf-8")

    # Verify real saved pages do not trigger the substring captcha check
    for fixture in FIXTURES_DIR.glob("*.html"):
        raw = fixture.read_text(encoding="utf-8")
        assert "cf-turnstile" not in raw and "g-recaptcha" not in raw

    async def _noop_sleep(_delay: float) -> None:
        return None

    monkeypatch.setattr("bronze.crawler.asyncio.sleep", _noop_sleep)

    attempts = {"429_then_ok": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/drugs/missing-404":
            return httpx.Response(404, text="Not Found")
        if path == "/drugs/rate-limited-ok-74467":
            attempts["429_then_ok"] += 1
            if attempts["429_then_ok"] < 2:
                return httpx.Response(429, text="Too Many Requests")
            return httpx.Response(200, text=dolo_html)
        if path == "/drugs/always-429":
            return httpx.Response(429, text="Too Many Requests")
        if path == "/drugs/turnstile-gate":
            return httpx.Response(200, text='<div class="cf-turnstile"></div>')
        if path == "/drugs/recaptcha-gate":
            return httpx.Response(200, text='<div class="g-recaptcha"></div>')
        return httpx.Response(500, text="Unexpected")

    transport = httpx.MockTransport(handler)

    async def _run():
        async with httpx.AsyncClient(transport=transport) as client:
            res_404 = await fetch_and_extract(client, "https://www.1mg.com/drugs/missing-404", retries=3)
            res_429_ok = await fetch_and_extract(client, "https://www.1mg.com/drugs/rate-limited-ok-74467", retries=3)
            res_429_fail = await fetch_and_extract(client, "https://www.1mg.com/drugs/always-429", retries=2)
            res_cf = await fetch_and_extract(client, "https://www.1mg.com/drugs/turnstile-gate", retries=2)
            res_rc = await fetch_and_extract(client, "https://www.1mg.com/drugs/recaptcha-gate", retries=2)
            return res_404, res_429_ok, res_429_fail, res_cf, res_rc

    res_404, res_429_ok, res_429_fail, res_cf, res_rc = asyncio.run(_run())

    assert res_404[1:] == ("not_found", 404, None)
    assert res_429_ok[1] == "ok"
    assert res_429_ok[2] == 200
    assert res_429_ok[3]["medicine_id"] == "1mg_drug_74467"
    assert attempts["429_then_ok"] == 2
    assert res_429_fail[1:] == ("failed", 429, None)
    assert res_cf[1:] == ("blocked_captcha", 200, None)
    assert res_rc[1:] == ("blocked_captcha", 200, None)


def test_combined_writer_recovers_unclosed_array_and_seeds_checkpoint(tmp_path):
    from bronze.crawler import count_ok_urls, seed_state_from_output_file

    out_path = tmp_path / "part_01.json"
    # Simulate an abrupt mid-crawl crash before closing ']' was written
    out_path.write_text(
        '[\n{"medicine_id": "1mg_1", "source_url": "https://www.1mg.com/drugs/a-1"},\n',
        encoding="utf-8",
    )

    writer = CombinedWriter(out_path, fmt="json")
    writer.write({"medicine_id": "1mg_2", "source_url": "https://www.1mg.com/drugs/b-2"})
    writer.close()

    parsed = json.loads(out_path.read_text(encoding="utf-8"))
    assert [r["medicine_id"] for r in parsed] == ["1mg_1", "1mg_2"]

    db_path = tmp_path / "crawl_state_part_01.sqlite"
    assert seed_state_from_output_file(db_path, out_path, fmt="json") == 2
    assert count_ok_urls(db_path) == 2
    conn = init_state_db(db_path)
    try:
        pending = filter_pending_urls(
            [
                "https://www.1mg.com/drugs/a-1",
                "https://www.1mg.com/drugs/b-2",
                "https://www.1mg.com/drugs/c-3",
            ],
            conn,
            limit=None,
        )
        assert pending == ["https://www.1mg.com/drugs/c-3"]
    finally:
        conn.close()


def test_urls_txt_helpers_filter_dedup_and_hash_order_independently(tmp_path):
    from bronze.mapper import compute_urls_sha256, load_urls_from_txt, write_urls_txt

    txt = tmp_path / "urls.txt"
    txt.write_text(
        "# comment\n"
        "https://www.1mg.com/drugs/a-1\n"
        "https://www.1mg.com/drugs/a-1\n"
        "https://www.1mg.com/about\n"
        "https://www.1mg.com/generics/b-2\n",
        encoding="utf-8",
    )
    loaded = load_urls_from_txt(txt)
    assert loaded == ["https://www.1mg.com/drugs/a-1", "https://www.1mg.com/generics/b-2"]
    assert compute_urls_sha256(loaded) == compute_urls_sha256(list(reversed(loaded)))

    out = write_urls_txt(tmp_path / "saved.txt", loaded)
    assert out.read_text(encoding="utf-8") == "https://www.1mg.com/drugs/a-1\nhttps://www.1mg.com/generics/b-2\n"
