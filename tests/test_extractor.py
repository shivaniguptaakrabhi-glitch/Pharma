"""Extractor tests against real saved Tata 1mg HTML fixtures."""

from pathlib import Path

from bronze.extractor import extract_1mg_record

FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures"


def _assert_no_empty_values(obj):
    if isinstance(obj, dict):
        assert len(obj) > 0
        for v in obj.values():
            _assert_no_empty_values(v)
    elif isinstance(obj, list):
        assert len(obj) > 0
        for item in obj:
            _assert_no_empty_values(item)
    elif isinstance(obj, str):
        assert obj.strip() != ""
    else:
        assert obj is not None


def test_extract_dolo_650_html():
    html_text = (FIXTURES_DIR / "dolo_650.html").read_text(encoding="utf-8")
    record = extract_1mg_record("https://www.1mg.com/drugs/dolo-650-tablet-74467", html_text)

    assert record is not None
    assert record["medicine_id"] == "1mg_drug_74467"
    assert record["medicineName"] == "Dolo 650 Tablet"
    assert record["medicine_type"] == "rx"
    assert record["mrp"] == 32.28
    assert record["salt_composition"] == "Paracetamol (650mg)"
    assert record["pack_quantity"] == 15
    assert record["pack_unit"] == "tablets"
    assert record["prescription_required"] is True

    img = record.get("product_image_url", "")
    assert img.startswith("https://onemg.gumlet.io/")
    assert "l_watermark_" not in img
    assert "hx2gxivwmeoxxxsc1hix" not in img

    assert record["if_miss"].startswith("If you miss a dose of Dolo 650 Tablet")
    assert record["overdose_information"].startswith("Overdose may cause serious harm")
    assert record["country_of_origin"] == "India"

    _assert_no_empty_values(record)


def test_extract_apmol_skips_placeholder_images():
    html_text = (FIXTURES_DIR / "apmol_placeholder.html").read_text(encoding="utf-8")
    record = extract_1mg_record("https://www.1mg.com/drugs/apmol-650mg-tablet-764652", html_text)

    assert record is not None
    assert record["medicine_id"] == "1mg_drug_557944"
    assert record["medicineName"] == "Apmol 650mg Tablet"
    assert record["mrp"] == 18.75
    assert record["country_of_origin"] == "India"
    assert "product_image_url" not in record
    assert "product_images" not in record

    _assert_no_empty_values(record)


def test_extract_empty_html_returns_none():
    assert extract_1mg_record("https://www.1mg.com/drugs/empty-123", "<html><body>No data</body></html>") is None
