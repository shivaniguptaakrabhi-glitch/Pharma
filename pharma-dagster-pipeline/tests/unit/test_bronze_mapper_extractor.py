"""Unit tests for bronze/mapper.py, bronze/extractor.py, and bronze/crawler.py."""

from __future__ import annotations

import json
from pathlib import Path

from bronze.tata_1mg.crawler import filter_pending_urls, init_state_db
from bronze.tata_1mg.extractor import (
    clean_list_items,
    clean_text,
    extract_1mg_record,
    parse_embedded_payload,
    parse_pack,
    parse_storage_flags,
    prune_empty,
)
from bronze.tata_1mg.mapper import filter_mapped_urls, is_required_url


def test_mapper_is_required_url_and_filter():
    assert is_required_url("https://www.1mg.com/drugs/dolo-650-123") is True
    assert is_required_url("https://www.1mg.com/generics/paracetamol-456") is True
    assert is_required_url("https://www.1mg.com/drugs/dolo-650-123?utm=1") is False
    assert is_required_url("https://www.1mg.com/otc/something-1") is False
    assert is_required_url("https://www.1mg.com/drugs/a/b") is False

    raw = [
        {"url": "https://www.1mg.com/drugs/dolo-650-123"},
        {"url": "https://www.1mg.com/drugs/dolo-650-123"},  # duplicate
        {"url": "https://www.1mg.com/otc/skip-1"},
        {"url": "https://www.1mg.com/generics/paracetamol-456"},
    ]
    assert filter_mapped_urls(raw) == [
        "https://www.1mg.com/drugs/dolo-650-123",
        "https://www.1mg.com/generics/paracetamol-456",
    ]


def test_extractor_text_pack_storage_and_prune():
    assert clean_text("<p>Hello &amp; <b>world</b></p>") == "Hello & world"
    assert clean_list_items("<ul><li>One</li><li>Two</li></ul>") == ["One", "Two"]
    assert prune_empty({"a": "", "b": None, "c": 0, "d": False, "e": ["", "ok"]}) == {
        "c": 0,
        "d": False,
        "e": ["ok"],
    }

    assert parse_pack("10 tablets") == (10, "tablets")
    assert parse_pack("100 ml") == (100, "ml")

    flags = parse_storage_flags("Store below 30°C. Protect from light and moisture.")
    assert flags.get("storage_temperature_max") == 30
    assert flags.get("protect_from_light") is True
    assert flags.get("protect_from_moisture") is True


def test_extractor_parse_embedded_payload_and_extract_drug():
    state_obj = {
        "drugPageReducer": {
            "staticData": {
                "sku": {
                    "id": 123,
                    "name": "Dolo 650 Tablet",
                    "manufacturerName": "Micro Labs Ltd",
                }
            },
            "dynamicData": {
                "priceBox": {"mrp": 30.5},
            },
        }
    }
    ld_obj = {"@type": "Drug", "name": "Dolo 650 Tablet", "url": "https://www.1mg.com/drugs/dolo-650-123"}
    html_doc = f"""
    <html><head>
      <script type="application/ld+json">{json.dumps(ld_obj)}</script>
      <script>window.__INITIAL_STATE__ = {json.dumps(state_obj)};</script>
    </head><body></body></html>
    """
    state, ld = parse_embedded_payload(html_doc)
    assert "drugPageReducer" in state
    assert ld["@type"] == "Drug"

    rec = extract_1mg_record("https://www.1mg.com/drugs/dolo-650-123", html_doc)
    assert rec is not None
    assert rec["source_url"] == "https://www.1mg.com/drugs/dolo-650-123"
    assert rec["medicine_id"] == "1mg_drug_123"


def test_crawler_state_db_and_filter_pending_urls(tmp_path: Path):
    db = tmp_path / "state.sqlite"
    conn = init_state_db(db)
    try:
        conn.execute("INSERT INTO crawl_status VALUES ('https://www.1mg.com/drugs/a-1', 'ok', 200, 1.0)")
        conn.commit()
        pending = filter_pending_urls(
            ["https://www.1mg.com/drugs/a-1", "https://www.1mg.com/drugs/b-2", "https://www.1mg.com/drugs/c-3"],
            conn,
            limit=1,
        )
        assert pending == ["https://www.1mg.com/drugs/b-2"]
    finally:
        conn.close()
