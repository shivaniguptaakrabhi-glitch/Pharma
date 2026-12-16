"""Extractor tests against real saved Tata 1mg HTML fixtures."""

from pathlib import Path

from bronze.extractor import extract_1mg_record, parse_storage_flags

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


def test_parse_storage_flags_negated_do_not_store_and_existing_patterns():
    assert parse_storage_flags("Do not store above 30°C") == {"storage_temperature_max": 30.0}
    assert parse_storage_flags("Do not store below 2°C") == {"storage_temperature_min": 2.0}
    assert parse_storage_flags("Store below 30°C") == {"storage_temperature_max": 30.0}
    assert parse_storage_flags("Store above 15°C") == {"storage_temperature_min": 15.0}
    assert parse_storage_flags("2 - 8°C") == {"storage_temperature_min": 2.0, "storage_temperature_max": 8.0}
    assert parse_storage_flags("Store below 25°C. Protect from light & moisture.") == {
        "storage_temperature_max": 25.0,
        "protect_from_light": True,
        "protect_from_moisture": True,
    }


def test_extract_real_generic_and_otc_fixtures_and_list_handling():
    gen_html = (FIXTURES_DIR / "chlorphenesin_generic.html").read_text(encoding="utf-8")
    gen_rec = extract_1mg_record("https://www.1mg.com/generics/chlorphenesin-209575", gen_html)
    assert gen_rec is not None
    assert gen_rec["medicine_id"] == "1mg_generic_209575"
    assert gen_rec["medicine_type"] == "generic"
    assert isinstance(gen_rec["use_of"], list)
    assert isinstance(gen_rec["warnings_and_precautions"], list)
    assert len(gen_rec["warnings_and_precautions"]) == 6
    assert isinstance(gen_rec["common_side_effect"], list)
    assert gen_rec["common_side_effect"] == ["No common side effects seen"]
    _assert_no_empty_values(gen_rec)

    otc_html = (FIXTURES_DIR / "himalaya_otc.html").read_text(encoding="utf-8")
    otc_rec = extract_1mg_record(
        "https://www.1mg.com/otc/himalaya-diabecon-ds-tablet-manages-blood-sugar-level-otc268145",
        otc_html,
    )
    assert otc_rec is not None
    assert otc_rec["medicine_id"] == "1mg_otc_268145"
    assert otc_rec["medicine_type"] == "otc"
    assert otc_rec["prescription_required"] is False
    _assert_no_empty_values(otc_rec)

    # Generic HTML list items must not flatten into a single string
    syn_generic = (
        '<script>window.__INITIAL_STATE__ = {"genericSaltPageReducer": {"data": {"composition": {"value": '
        '{"id": 999, "name": "TestSalt", "uses": {"displayText": "<ul><li>Fever</li><li>Pain</li></ul>"}, '
        '"precautions": {"displayText": "<ul><li>Warn A</li><li>Warn B</li></ul>"}}}}}};</script>'
    )
    syn_g = extract_1mg_record("https://www.1mg.com/generics/test-999", syn_generic)
    assert syn_g is not None
    assert syn_g["use_of"] == ["Fever", "Pain"]
    assert syn_g["warnings_and_precautions"] == ["Warn A", "Warn B"]

    # OTC key_ingredients HTML list must join with ", " separator
    syn_otc = (
        '<script>window.__INITIAL_STATE__ = {"otcPageReducer": {"staticData": {"sku": {'
        '"id": 888, "name": "Test OTC", "key_ingredients": {"display_text": "<ul><li>Zinc</li><li>Vitamin C</li></ul>"}'
        '}}}};</script>'
    )
    syn_o = extract_1mg_record("https://www.1mg.com/otc/test-otc888", syn_otc)
    assert syn_o is not None
    assert syn_o["salt_composition"] == "Zinc, Vitamin C"
    assert [i["ingredient_name"] for i in syn_o["ingredients"]] == ["Zinc", "Vitamin C"]


def test_parse_salt_ingredients_various_formats():
    from bronze.extractor import parse_salt_ingredients

    assert parse_salt_ingredients("Amoxicillin (30mg) + Something Else (40mg)") == [
        {"ingredient_name": "Amoxicillin", "ingredient_strength_raw": "30mg", "ingredient_strength": "30", "ingredient_unit": "mg"},
        {"ingredient_name": "Something Else", "ingredient_strength_raw": "40mg", "ingredient_strength": "40", "ingredient_unit": "mg"},
    ]
    assert parse_salt_ingredients("Aceclofenac 10mg and Paracetamol 5mg") == [
        {"ingredient_name": "Aceclofenac", "ingredient_strength_raw": "10mg", "ingredient_strength": "10", "ingredient_unit": "mg"},
        {"ingredient_name": "Paracetamol", "ingredient_strength_raw": "5mg", "ingredient_strength": "5", "ingredient_unit": "mg"},
    ]
    assert parse_salt_ingredients("Amoxicillin 30 mg + Something Else 40 mg") == [
        {"ingredient_name": "Amoxicillin", "ingredient_strength_raw": "30 mg", "ingredient_strength": "30", "ingredient_unit": "mg"},
        {"ingredient_name": "Something Else", "ingredient_strength_raw": "40 mg", "ingredient_strength": "40", "ingredient_unit": "mg"},
    ]
    assert parse_salt_ingredients("Vitamin D3 (60,000 IU)") == [
        {"ingredient_name": "Vitamin D3", "ingredient_strength_raw": "60,000 IU", "ingredient_strength": "60000", "ingredient_unit": "IU"},
    ]
    assert parse_salt_ingredients("Vitamin B1 (Thiamine) (10mg)") == [
        {"ingredient_name": "Vitamin B1 (Thiamine)", "ingredient_strength_raw": "10mg", "ingredient_strength": "10", "ingredient_unit": "mg"},
    ]
    assert parse_salt_ingredients("Amoxicillin (500mg/5ml)") == [
        {"ingredient_name": "Amoxicillin", "ingredient_strength_raw": "500mg/5ml", "ingredient_strength": "500", "ingredient_unit": "mg/5ml"},
    ]
