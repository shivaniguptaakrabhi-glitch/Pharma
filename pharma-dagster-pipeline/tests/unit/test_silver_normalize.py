"""Unit tests for silver/normalize.py."""

from __future__ import annotations

from silver.normalization.normalize import normalize_record, normalize_strength_unit, parse_salt_ingredients


def test_parse_salt_ingredients_splits_and_extracts_units():
    result = parse_salt_ingredients("Paracetamol (650mg) + Caffeine 50 mg")
    assert len(result) == 2
    assert result[0]["ingredient_name"] == "Paracetamol"
    assert result[0]["ingredient_strength"] == "650"
    assert result[0]["ingredient_unit"] == "mg"

    assert result[1]["ingredient_name"] == "Caffeine"
    assert result[1]["ingredient_strength"] == "50"
    assert result[1]["ingredient_unit"] == "mg"


def test_parse_salt_ingredients_preserves_parentheses_commas():
    result = parse_salt_ingredients("Vitamin D3 (1,000 IU) & Calcium (500 mg)")
    assert len(result) == 2
    assert result[0]["ingredient_strength"] == "1000"
    assert result[0]["ingredient_unit"] == "IU"


def test_normalize_strength_unit():
    assert normalize_strength_unit("mgs") == "mg"
    assert normalize_strength_unit("gm") == "g"
    assert normalize_strength_unit("ug") == "mcg"


def test_normalize_record_verifies_image_key_and_computes_hash():
    raw = {
        "medicine_id": "1mg_drug_123",
        "medicineName": "Dolo 650 Tablet",
        "source_url": "https://www.1mg.com/drugs/dolo-650-tablet-123",
        "mrp": "30.50",
        "image_key": "1mg/images/123.jpg",
        "r2_image_url": "https://cdn.example.com/1mg/images/123.jpg",
    }
    verified = {"1mg/images/123.jpg"}

    out = normalize_record(
        raw,
        s3_image_prefix="1mg/images",
        verified_image_keys=verified,
        public_base_url="https://cdn.example.com",
    )
    assert out["medicine_id"] == "1mg_drug_123"
    assert out["medicineName"] == "Dolo 650 Tablet"
    assert out["image_s3_key"] == "1mg/images/123.jpg"
    assert out["image_storage_url"] == "https://cdn.example.com/1mg/images/123.jpg"
    assert "image_key" not in out
    assert "r2_image_url" not in out
    assert out["content_hash"]

    # Deterministic content_hash
    out2 = normalize_record(
        raw,
        s3_image_prefix="1mg/images",
        verified_image_keys=verified,
        public_base_url="https://cdn.example.com",
    )
    assert out["content_hash"] == out2["content_hash"]

    # Unverified image key is omitted
    out_missing = normalize_record(raw, s3_image_prefix="1mg/images", verified_image_keys=set())
    assert "image_s3_key" not in out_missing
