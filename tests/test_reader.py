"""Tests for incremental JSON/JSONL streaming, permissive validation, timestamps, and dlt batching."""

import json
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch

import dlt
import pytest
from dlt.pipeline.exceptions import PipelineStepFailed
from pydantic import ValidationError

import silver.normalize as normalize_mod
from silver.dlt_loader import (
    abort_pending_source,
    fetch_chunk_hashes,
    list_pending_sources,
    make_silver_resources,
    recover_pending_source,
    run_dlt_silver,
)
from silver.normalize import (
    JSONStreamError,
    compute_content_hash,
    iter_json_array_stream,
    iter_json_stream,
    iter_jsonl_stream,
    iter_s3_records,
    normalize_record,
    run_pipeline,
)


def _chunk_bytes(data: bytes, step: int):
    for i in range(0, len(data), step):
        yield data[i : i + step]


@pytest.mark.parametrize("chunk_size", [1, 2, 3, 5, 7])
@pytest.mark.parametrize("fmt", ["json_array", "jsonl"])
def test_iter_json_stream_handles_multibyte_splits(chunk_size: int, fmt: str):
    records = [
        {
            "medicine_id": "1mg_drug_1",
            "medicineName": "Dolo 650°C Tablet ₹32.28 — पैरासिटामोल 💊",
            "source_url": "https://www.1mg.com/drugs/dolo-650-tablet-74467",
            "introduction": "Store below 30°C • Price ₹32.28’s strip",
        },
        {
            "medicine_id": "1mg_drug_2",
            "medicineName": "क्रोसिन 500mg €1.50 – μg dose",
            "source_url": "https://www.1mg.com/drugs/crocin-500-2",
            "benefits": "Relief from fever — बुखार और दर्द में आराम 👍",
        },
    ]

    if fmt == "json_array":
        payload = json.dumps(records, ensure_ascii=False).encode("utf-8")
    else:
        payload = ("\n".join(json.dumps(r, ensure_ascii=False) for r in records) + "\n").encode("utf-8")

    parsed = list(iter_json_stream(_chunk_bytes(payload, chunk_size)))
    assert parsed == records


def test_iter_json_array_rejects_unclosed_array_and_syntax_errors_with_location():
    # Missing closing ']' must raise JSONStreamError (cannot accept incomplete JSON array)
    truncated = b'[{"medicine_id": "1mg_1"},\n {"medicine_id": "1mg_2"}'
    with pytest.raises(JSONStreamError) as exc_info:
        list(iter_json_array_stream(_chunk_bytes(truncated, 7), source="truncated.json"))
    assert "unexpected EOF before closing ']'" in str(exc_info.value)
    assert exc_info.value.line == 2
    assert exc_info.value.record_index == 2

    # Trailing comma inside JSON array must raise with line/col location
    trailing_comma = b'[{"medicine_id": "1mg_1"},\n]'
    with pytest.raises(JSONStreamError) as trailing_exc:
        list(iter_json_array_stream(_chunk_bytes(trailing_comma, 5), source="comma.json"))
    assert "Trailing comma" in str(trailing_exc.value)
    assert trailing_exc.value.line == 2

    # Missing comma between objects must raise with location
    missing_comma = b'[{"medicine_id": "1mg_1"} {"medicine_id": "1mg_2"}]'
    with pytest.raises(JSONStreamError) as miss_exc:
        list(iter_json_stream(_chunk_bytes(missing_comma, 4), fmt="json", source="nocomma.json"))
    assert "Expected ',' or ']'" in str(miss_exc.value)
    assert miss_exc.value.line == 1

    # Trailing garbage after ']' must raise
    after_close = b'[{"medicine_id": "1mg_1"}]\ngarbage'
    with pytest.raises(JSONStreamError) as trail_exc:
        list(iter_json_array_stream(_chunk_bytes(after_close, 8), source="trail.json"))
    assert trail_exc.value.line == 2


def test_iter_jsonl_stream_separate_and_reports_error_location():
    bad_jsonl = b'{"medicine_id": "1"}\n{"medicine_id": "2"\n'
    with pytest.raises(JSONStreamError) as exc_info:
        list(iter_jsonl_stream(_chunk_bytes(bad_jsonl, 6), source="bad.jsonl"))
    assert exc_info.value.line == 2
    assert exc_info.value.record_index == 1

    good_jsonl = b'{"medicine_id": "1"}\n\n{"medicine_id": "2"}'
    assert list(iter_jsonl_stream(_chunk_bytes(good_jsonl, 5))) == [
        {"medicine_id": "1"},
        {"medicine_id": "2"},
    ]


def test_postgres_path_removed_from_normalize():
    assert not hasattr(normalize_mod, "load_into_postgres")


def test_inconsistent_types_missing_fields_and_extra_preservation():
    # Minimal record missing optional medicine fields (including timestamps) is acceptable
    minimal = normalize_record({"medicine_id": "1mg_min_1"})
    assert minimal["medicine_id"] == "1mg_min_1"
    assert minimal["source_name"] == "Tata 1mg"
    assert len(minimal["content_hash"]) == 64

    # Inconsistent types + nested extra fields + unknown top-level fields + URL preservation
    varied = normalize_record(
        {
            "medicine_id": "1mg_var_1",
            "medicineName": "Dolo 650",
            "lactationInteraction": {
                "status": "SAFE IF PRESCRIBED",
                "description": "Consult doctor",
                "custom_nested_flag": True,
                "rating_code": 2,
            },
            "alcoholInteraction": "Unsafe",
            "use_of": "Fever",
            "warnings_and_precautions": ["Avoid alcohol", "  "],
            "pack_quantity": 10.5,
            "availability_status": "Discontinued Temp",
            "product_image_url": "https://onemg.gumlet.io/cropped/pic.jpg?w=500",
            "product_images": ["https://onemg.gumlet.io/cropped/pic1.jpg", "https://onemg.gumlet.io/cropped/pic2.jpg"],
            "source_url": "https://www.1mg.com/drugs/dolo-650-74467",
            "ingredients": [
                {
                    "ingredient_name": "Paracetamol",
                    "ingredient_strength": "650",
                    "ingredient_unit": "MG",
                    "cas_number": "103-90-2",
                },
                {
                    "ingredient_name": "Cholecalciferol",
                    "ingredient_strength": "60000 IU",
                },
                {
                    "ingredient_name": "Mixed Salt",
                    "ingredient_strength": "10mg + 5mg",
                },
            ],
            "safety_advise": {
                "pregnancy": {"status": "CAUTION", "custom_source": "CDS"},
                "notes": "See leaflet",
            },
            "custom_top_level_field": {"alpha": 1},
        }
    )
    assert varied["lactationInteraction"]["custom_nested_flag"] is True
    assert varied["alcoholInteraction"] == {"description": "Unsafe"}
    assert varied["use_of"] == ["Fever"]
    assert varied["warnings_and_precautions"] == ["Avoid alcohol"]
    assert varied["pack_quantity"] == Decimal("10.5")
    assert isinstance(varied["pack_quantity"], Decimal)
    assert varied["availability_status"] == "discontinued_temp"
    assert str(varied["product_image_url"]) == "https://onemg.gumlet.io/cropped/pic.jpg?w=500"
    assert str(varied["source_url"]) == "https://www.1mg.com/drugs/dolo-650-74467"
    assert len(varied["product_images"]) == 2
    assert varied["ingredients"][0]["ingredient_strength_raw"] == "650"
    assert varied["ingredients"][0]["strength_value"] == Decimal("650")
    assert isinstance(varied["ingredients"][0]["strength_value"], Decimal)
    assert varied["ingredients"][0]["strength_unit"] == "mg"
    assert varied["ingredients"][0]["cas_number"] == "103-90-2"
    assert varied["ingredients"][1]["strength_value"] == Decimal("60000")
    assert varied["ingredients"][1]["strength_unit"] == "iu"
    assert varied["ingredients"][2]["ingredient_strength_raw"] == "10mg + 5mg"
    assert "strength_value" not in varied["ingredients"][2]
    assert varied["safety_advise"]["pregnancy"]["custom_source"] == "CDS"
    assert varied["custom_top_level_field"] == {"alpha": 1}


def test_normalize_derives_ingredients_from_salt_composition_and_computes_strength_mg():
    norm = normalize_record(
        {
            "medicine_id": "1mg_salt_auto",
            "medicineName": "Combo Capsule",
            "salt_composition": "Aceclofenac 10mg and Paracetamol 5mg + Clavulanic Acid 10 gm + Vitamin D3 (60,000 IU)",
        }
    )
    assert norm["salt_composition"] == "Aceclofenac 10mg and Paracetamol 5mg + Clavulanic Acid 10 gm + Vitamin D3 (60,000 IU)"
    ings = norm["ingredients"]
    assert [i["ingredient_name"] for i in ings] == ["Aceclofenac", "Paracetamol", "Clavulanic Acid", "Vitamin D3"]
    assert ings[0]["ingredient_strength_raw"] == "10mg"
    assert ings[0]["strength_value"] == Decimal("10")
    assert ings[0]["strength_unit"] == "mg"
    assert ings[0]["strength_mg"] == Decimal("10")

    assert ings[1]["ingredient_strength_raw"] == "5mg"
    assert ings[1]["strength_value"] == Decimal("5")
    assert ings[1]["strength_unit"] == "mg"
    assert ings[1]["strength_mg"] == Decimal("5")

    assert ings[2]["strength_value"] == Decimal("10")
    assert ings[2]["strength_unit"] == "g"
    assert ings[2]["strength_mg"] == Decimal("10000")

    assert ings[3]["strength_value"] == Decimal("60000")
    assert ings[3]["strength_unit"] == "iu"
    assert "strength_mg" not in ings[3]
    assert norm["combination_type"] == "Combination"
    assert norm["generic_name"] == "Aceclofenac, Paracetamol, Clavulanic Acid, Vitamin D3"


def test_parse_salt_ingredients_various_formats_in_silver():
    from silver.normalize import parse_salt_ingredients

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

    # Also upgrades stale ingredient entries lacking parsed strength
    enriched = normalize_record(
        {
            "medicine_id": "1mg_stale_ing",
            "medicineName": "Stale Ing Med",
            "salt_composition": "Aceclofenac (10mg) + Paracetamol (5mg)",
            "ingredients": [{"ingredient_name": "Aceclofenac"}, {"ingredient_name": "Paracetamol"}],
        }
    )
    assert [i["strength_value"] for i in enriched["ingredients"]] == [Decimal("10"), Decimal("5")]
    assert [i["strength_unit"] for i in enriched["ingredients"]] == ["mg", "mg"]


def test_content_hash_excludes_volatile_extracted_at_and_extraction_version():
    rec_t1 = normalize_record(
        {
            "medicine_id": "1mg_hash_1",
            "medicineName": "Dolo 650",
            "mrp": 32.28,
            "extracted_at": "2026-12-01T00:00:00Z",
            "extraction_version": "1.0.0",
        }
    )
    rec_t2 = normalize_record(
        {
            "medicine_id": "1mg_hash_1",
            "medicineName": "Dolo 650",
            "mrp": 32.28,
            "extracted_at": "2026-12-11T12:00:00Z",
            "extraction_version": "2.0.0",
        }
    )
    rec_changed = normalize_record(
        {
            "medicine_id": "1mg_hash_1",
            "medicineName": "Dolo 650",
            "mrp": 35.00,
            "extracted_at": "2026-12-11T12:00:00Z",
            "extraction_version": "2.0.0",
        }
    )
    assert rec_t1["content_hash"] == rec_t2["content_hash"]
    assert rec_t1["content_hash"] != rec_changed["content_hash"]
    assert (
        compute_content_hash({"a": 1, "extracted_at": "x", "extraction_version": "1.0"})
        == compute_content_hash({"a": 1, "extracted_at": "y", "extraction_version": "2.0"})
    )
    rec_changed = normalize_record(
        {
            "medicine_id": "1mg_hash_1",
            "medicineName": "Dolo 650",
            "mrp": 35.00,
            "extracted_at": "2026-12-11T12:00:00Z",
        }
    )
    assert rec_t1["content_hash"] == rec_t2["content_hash"]
    assert rec_t1["content_hash"] != rec_changed["content_hash"]
    assert compute_content_hash({"a": 1, "extracted_at": "x"}) == compute_content_hash({"a": 1, "extracted_at": "y"})


def test_timestamp_validation_missing_vs_valid_vs_invalid():
    # Missing / blank timestamps allowed -> omitted cleanly
    rec_missing = normalize_record(
        {
            "medicine_id": "1mg_ts_1",
            "source_last_updated": None,
            "lastupdate": "   ",
            "extracted_at": "",
        }
    )
    assert "source_last_updated" not in rec_missing
    assert "lastupdate" not in rec_missing
    assert "extracted_at" not in rec_missing

    # IST, UTC, and ISO timestamps converted properly
    rec_valid = normalize_record(
        {
            "medicine_id": "1mg_ts_2",
            "source_last_updated": "25 Nov 2026 | 01:03 PM (IST)",
            "lastupdate": "25 Nov 2026 | 07:33 AM (UTC)",
            "extracted_at": "2026-12-09T12:32:29Z",
        }
    )
    assert rec_valid["source_last_updated"] == "2026-11-25T13:03:00+05:30"
    assert rec_valid["lastupdate"] == "2026-11-25T07:33:00Z"
    assert rec_valid["extracted_at"] == "2026-12-09T12:32:29Z"

    # Malformed non-empty timestamps MUST fail loudly (never silently discarded)
    for field, bad_val in [
        ("source_last_updated", "not-a-date"),
        ("lastupdate", "99 Xyz 2026 | 99:99 (IST)"),
        ("extracted_at", "2026/99/99"),
        ("source_last_updated", 12345),
    ]:
        with pytest.raises(ValidationError):
            normalize_record({"medicine_id": "1mg_ts_bad", field: bad_val})


def test_normalize_record_sets_image_s3_key_only_when_verified():
    raw = {
        "medicine_id": "1mg_drug_74467",
        "medicineName": "Dolo 650 Tablet",
        "medicine_type": "rx",
        "product_image_url": "https://onemg.gumlet.io/cropped/mu5bahqxfrp28cut6que.jpg",
        "source_url": "https://www.1mg.com/drugs/dolo-650-tablet-74467",
        "extracted_at": "2026-12-11T00:00:00Z",
        "mrp": 32.28,
    }

    without_check = normalize_record(raw, s3_image_prefix="tata-1mg/images")
    assert "image_s3_key" not in without_check

    missing_in_r2 = normalize_record(
        raw,
        s3_image_prefix="tata-1mg/images",
        verified_image_keys={"tata-1mg/images/other.jpg"},
    )
    assert "image_s3_key" not in missing_in_r2

    present_in_r2 = normalize_record(
        raw,
        s3_image_prefix="tata-1mg/images",
        verified_image_keys={"tata-1mg/images/1mg_drug_74467.jpg"},
        public_base_url="https://pub.example.com/",
    )
    assert present_in_r2["image_s3_key"] == "tata-1mg/images/1mg_drug_74467.jpg"
    assert present_in_r2["image_storage_url"] == "https://pub.example.com/tata-1mg/images/1mg_drug_74467.jpg"

    encoded_rec = normalize_record(
        {**raw, "medicine_id": "1mg drug 99"},
        s3_image_prefix="tata 1mg/images",
        verified_image_keys={"tata 1mg/images/1mg drug 99.jpg"},
        public_base_url="https://pub.example.com/",
    )
    assert encoded_rec["image_storage_url"] == "https://pub.example.com/tata%201mg/images/1mg%20drug%2099.jpg"

    no_base_url = normalize_record(
        raw,
        s3_image_prefix="tata-1mg/images",
        verified_image_keys={"tata-1mg/images/1mg_drug_74467.jpg"},
        public_base_url="",
    )
    assert no_base_url["image_s3_key"] == "tata-1mg/images/1mg_drug_74467.jpg"
    assert "image_storage_url" not in no_base_url


def test_run_pipeline_writes_outputs_and_validation_error_location(tmp_path):
    in_file = tmp_path / "raw.jsonl"
    out_file = tmp_path / "norm.json"
    err_file = tmp_path / "errors.jsonl"
    in_file.write_text(
        "\n".join(
            [
                json.dumps({"medicine_id": "1mg_1", "medicineName": "Ok"}),
                json.dumps({"medicine_id": "1mg_2", "source_last_updated": "bad-ts", "source_url": "https://1mg.com/x"}),
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    stats = run_pipeline(
        input_path=in_file,
        s3_bucket=None,
        s3_key=None,
        output_path=out_file,
        errors_path=err_file,
        fmt="json",
        s3_image_prefix=None,
        s3_out_key=None,
    )
    assert stats == {"normalized": 1, "errors": 1}
    errs = [json.loads(line) for line in err_file.read_text(encoding="utf-8").splitlines() if line]
    assert errs[0]["record_index"] == 1
    assert errs[0]["medicine_id"] == "1mg_2"


def test_run_dlt_silver_chunked_dedup_changed_unchanged_and_quarantine(tmp_path):
    in_file = tmp_path / "batch.json"
    err_file = tmp_path / "errs.jsonl"

    unchanged_hash = normalize_record({"medicine_id": "1mg_1", "medicineName": "Med 1", "mrp": 10.0})["content_hash"]
    records = [
        # 1mg_1 unchanged -> skipped via chunk hash check
        {"medicine_id": "1mg_1", "medicineName": "Med 1", "mrp": 10.0, "extracted_at": "2026-12-11T01:00:00Z"},
        # 1mg_2 changed mrp -> submitted for merge
        {"medicine_id": "1mg_2", "medicineName": "Med 2", "mrp": 25.0, "extracted_at": "2026-12-11T01:00:00Z"},
        # 1mg_3 invalid mrp -> quarantined with raw payload + errors
        {"medicine_id": "1mg_3", "medicineName": "Bad Med", "mrp": -5.0, "source_url": "https://1mg.com/bad"},
        # 1mg_4 new record -> submitted for merge
        {"medicine_id": "1mg_4", "medicineName": "Med 4", "mrp": 40.0, "extracted_at": "2026-12-11T01:00:00Z"},
    ]
    in_file.write_text(json.dumps(records), encoding="utf-8")

    submitted_meds: list[str] = []
    submitted_quarantine: list[dict] = []

    def _fake_run(resources):
        meds_res, q_res = resources
        for item in meds_res:
            assert isinstance(item, dict)
            submitted_meds.append(item["medicine_id"])
        for q in q_res:
            submitted_quarantine.append(q)
        load_info = MagicMock()
        load_info.loads_ids = ["load_001"]
        load_info.raise_on_failed_jobs = MagicMock()
        return load_info

    fake_pipeline = MagicMock()
    fake_pipeline.run.side_effect = _fake_run
    fake_pipeline.last_trace.last_normalize_info.row_counts = {"medicines": 2, "quarantine_medicines": 1}

    chunk_queries: list[list[str]] = []

    def _fake_fetch_chunk_hashes(dsn, dataset_name, ids):
        chunk_queries.append(ids)
        return {"1mg_1": unchanged_hash, "1mg_2": "old_different_hash"}

    with (
        patch("silver.dlt_loader.dlt.pipeline", return_value=fake_pipeline),
        patch("silver.dlt_loader._SilverDb"),
        patch("silver.dlt_loader._get_postgres_row_count", return_value=2),
        patch("silver.dlt_loader.fetch_chunk_hashes", side_effect=_fake_fetch_chunk_hashes),
        patch("silver.dlt_loader.fetch_chunk_image_state", return_value={}),
        patch(
            "silver.dlt_loader._get_postgres_merge_counts",
            return_value={
                "postgres_total_rows": 3,
                "postgres_rows_written": 2,
                "inserted": 1,
                "updated": 1,
            },
        ),
    ):
        stats = run_dlt_silver(
            input_path=in_file,
            errors_path=err_file,
            pg_dsn="postgresql://mocked",
            hash_chunk_size=2,
            max_error_rate=None,
        )

    assert fake_pipeline.run.call_count == 1
    assert len(chunk_queries) == 2  # bounded chunks (2 + 1), never full-table scan or 1-per-row
    assert stats["normalized"] == 3
    assert stats["unchanged"] == 1
    assert stats["submitted"] == 2
    assert stats["quarantined"] == 1
    assert stats["inserted"] == 1
    assert stats["updated"] == 1
    assert submitted_meds == ["1mg_2", "1mg_4"]
    assert len(submitted_quarantine) == 1
    assert submitted_quarantine[0]["medicine_id"] == "1mg_3"
    assert submitted_quarantine[0]["raw_payload"]["mrp"] == -5.0
    assert submitted_quarantine[0]["validation_errors"]
    first_qid = submitted_quarantine[0]["quarantine_id"]

    # Deterministic quarantine_id across retries of the same broken record
    submitted_meds.clear()
    submitted_quarantine.clear()
    with (
        patch("silver.dlt_loader.dlt.pipeline", return_value=fake_pipeline),
        patch("silver.dlt_loader._SilverDb"),
        patch("silver.dlt_loader._get_postgres_row_count", return_value=2),
        patch("silver.dlt_loader.fetch_chunk_hashes", side_effect=_fake_fetch_chunk_hashes),
        patch("silver.dlt_loader.fetch_chunk_image_state", return_value={}),
        patch(
            "silver.dlt_loader._get_postgres_merge_counts",
            return_value={
                "postgres_total_rows": 3,
                "postgres_rows_written": 2,
                "inserted": 1,
                "updated": 1,
            },
        ),
    ):
        run_dlt_silver(
            input_path=in_file,
            errors_path=err_file,
            pg_dsn="postgresql://mocked",
            hash_chunk_size=2,
            max_error_rate=None,
        )
    assert submitted_quarantine[0]["quarantine_id"] == first_qid


def test_postgres_row_count_propagates_db_errors(tmp_path):
    import psycopg
    in_file = tmp_path / "data.json"
    in_file.write_text('[{"medicine_id": "1mg_1"}]', encoding="utf-8")

    with patch("silver.dlt_loader.psycopg.connect", side_effect=psycopg.OperationalError("connection refused")):
        with pytest.raises(psycopg.OperationalError, match="connection refused"):
            run_dlt_silver(
                input_path=in_file,
                errors_path=tmp_path / "errs.jsonl",
                pg_dsn="postgresql://unused",
            )


def test_iter_s3_records_closes_body_on_completion_interruption_and_error():
    class _TrackingBody:
        def __init__(self, chunks: list[bytes]):
            self._chunks = chunks
            self.closed = False

        def iter_chunks(self, chunk_size: int = 1024):
            yield from self._chunks

        def close(self):
            self.closed = True

    fake_s3 = MagicMock()

    # 1. Normal completion closes body
    body_ok = _TrackingBody([b'[{"medicine_id": "1mg_1"}, {"medicine_id": "1mg_2"}]'])
    fake_s3.get_object.return_value = {"Body": body_ok}
    with patch("silver.normalize.get_s3_client", return_value=fake_s3):
        rows = list(iter_s3_records("b", "k.json"))
    assert len(rows) == 2
    assert body_ok.closed is True

    # 2. Mid-stream interruption (generator.close) closes body
    body_interrupt = _TrackingBody([b'[{"medicine_id": "1mg_1"},', b' {"medicine_id": "1mg_2"}]'])
    fake_s3.get_object.return_value = {"Body": body_interrupt}
    with patch("silver.normalize.get_s3_client", return_value=fake_s3):
        gen = iter_s3_records("b", "k.json")
        first = next(gen)
        assert first["medicine_id"] == "1mg_1"
        gen.close()
    assert body_interrupt.closed is True

    # 3. Framing error closes body before propagating JSONStreamError
    body_err = _TrackingBody([b'[{"medicine_id": "1mg_1"}'])
    fake_s3.get_object.return_value = {"Body": body_err}
    with patch("silver.normalize.get_s3_client", return_value=fake_s3):
        with pytest.raises(JSONStreamError):
            list(iter_s3_records("b", "broken.json"))
    assert body_err.closed is True


def test_dlt_schema_evolution_types_child_tables_quarantine_and_interrupted_rerun(tmp_path):
    # Run 1: base records + nested child lists + JSONB + decimal + timestamp + quarantined bad row
    in_run1 = tmp_path / "run1.json"
    in_run1.write_text(
        json.dumps(
            [
                {
                    "medicine_id": "1mg_1",
                    "medicineName": "Dolo 650 Tablet",
                    "mrp": 32.28,
                    "pack_quantity": 15,
                    "prescription_required": True,
                    "extracted_at": "2026-12-11T00:00:00Z",
                    "source_url": "https://www.1mg.com/drugs/dolo-650-74467",
                    "product_image_url": "https://onemg.gumlet.io/dolo.jpg",
                    "product_images": ["https://onemg.gumlet.io/dolo.jpg", "https://onemg.gumlet.io/dolo2.jpg"],
                    "lactationInteraction": "Consult doctor",
                    "fact_box": {"Chemical Class": "Anilides"},
                    "ingredients": [{"ingredient_name": "Paracetamol", "ingredient_strength": "650mg"}],
                    "use_of": "Fever",
                },
                {
                    "medicine_id": "1mg_bad",
                    "medicineName": "Bad Ts",
                    "extracted_at": "not-a-timestamp",
                    "source_url": "https://www.1mg.com/drugs/bad-1",
                },
            ]
        ),
        encoding="utf-8",
    )

    out_bucket = str(tmp_path / "dlt_out")
    dlt_dir = str(tmp_path / "dlt_pipelines")
    dest = dlt.destinations.filesystem(bucket_url=out_bucket)

    stats1 = run_dlt_silver(
        input_path=in_run1,
        errors_path=tmp_path / "errs1.jsonl",
        dataset_name="pharma",
        destination=dest,
        pipelines_dir=dlt_dir,
        max_error_rate=None,
    )
    assert stats1["submitted"] == 1
    assert stats1["quarantined"] == 1
    assert stats1["dlt_normalized_rows"] == 1
    assert stats1["dlt_quarantine_rows"] == 1

    # Run 2: schema evolution (new top-level column + new nested child table + modified child list)
    in_run2 = tmp_path / "run2.json"
    in_run2.write_text(
        json.dumps(
            [
                {
                    "medicine_id": "1mg_1",
                    "medicineName": "Dolo 650 Tablet",
                    "mrp": 34.00,
                    "source_url": "https://www.1mg.com/drugs/dolo-650-74467",
                    "ingredients": [{"ingredient_name": "Paracetamol", "ingredient_strength": "650mg", "is_primary": True}],
                    "use_of": ["Fever", "Pain"],
                    "new_regulatory_tag": "OTC-APPROVED",
                    "alternate_packs": [{"pack_label": "30 tabs", "pack_mrp": 60.0}],
                }
            ]
        ),
        encoding="utf-8",
    )
    stats2 = run_dlt_silver(
        input_path=in_run2,
        errors_path=tmp_path / "errs2.jsonl",
        dataset_name="pharma",
        destination=dlt.destinations.filesystem(bucket_url=out_bucket),
        pipelines_dir=dlt_dir,
    )
    assert stats2["submitted"] == 1
    assert stats2["dlt_normalized_rows"] == 1

    # Verify evolved schema types and contracts directly from dlt schema state
    pipeline = dlt.attach(pipeline_name="tata_1mg_silver", pipelines_dir=dlt_dir)
    schema = pipeline.default_schema
    meds_cols = schema.tables["medicines"]["columns"]
    assert meds_cols["mrp"]["data_type"] == "decimal"
    assert meds_cols["prescription_required"]["data_type"] == "bool"
    assert meds_cols["extracted_at"]["data_type"] == "timestamp"
    assert meds_cols["fact_box"]["data_type"] == "json"
    assert meds_cols["lactation_interaction"]["data_type"] == "json"
    assert meds_cols["source_url"]["data_type"] == "text"
    assert meds_cols["new_regulatory_tag"]["data_type"] == "text"
    assert schema.tables["medicines"]["write_disposition"] == "merge"
    assert meds_cols["medicine_id"]["primary_key"] is True
    assert "medicines__alternate_packs" in schema.tables
    assert "medicines__ingredients" in schema.tables
    assert "medicines__use_of" in schema.tables
    assert "medicines__product_images" in schema.tables
    assert "quarantine_medicines" in schema.tables
    assert schema.tables["quarantine_medicines"]["write_disposition"] == "merge"
    assert schema.tables["quarantine_medicines"]["columns"]["quarantine_id"]["primary_key"] is True

    ing_cols = schema.tables["medicines__ingredients"]["columns"]
    assert ing_cols["ingredient_strength_raw"]["data_type"] == "text"
    assert ing_cols["strength_value"]["data_type"] == "decimal"
    assert ing_cols["strength_unit"]["data_type"] == "text"
    assert ing_cols["is_primary"]["data_type"] == "bool"

    # Simulated interrupted run raises cleanly and rerun on fixed file succeeds without duplicate PKs
    broken_file = tmp_path / "interrupted.json"
    broken_file.write_text('[{"medicine_id": "1mg_int_1"}', encoding="utf-8")
    with pytest.raises((PipelineStepFailed, JSONStreamError)) as exc_info:
        run_dlt_silver(
            input_path=broken_file,
            errors_path=tmp_path / "errs_int.jsonl",
            dataset_name="pharma",
            destination=dlt.destinations.filesystem(bucket_url=out_bucket),
            pipelines_dir=dlt_dir,
        )
    assert "Incomplete JSON array" in str(exc_info.value)

    broken_file.write_text('[{"medicine_id": "1mg_int_1", "medicineName": "Recovered"}]', encoding="utf-8")
    rec_stats = run_dlt_silver(
        input_path=broken_file,
        errors_path=tmp_path / "errs_int.jsonl",
        dataset_name="pharma",
        destination=dlt.destinations.filesystem(bucket_url=out_bucket),
        pipelines_dir=dlt_dir,
    )
    assert rec_stats["submitted"] == 1
    assert rec_stats["dlt_normalized_rows"] == 1


def test_consistent_category_and_therapeutic_class_casing_with_acronyms():
    r1 = normalize_record(
        {
            "medicine_id": "1mg_cat_1",
            "medicine_type": "rx",
            "therapeutic_class": "HORMONES",
            "drug_category": "HORMONES",
        }
    )
    assert r1["therapeutic_class"] == "Hormones"
    assert r1["drug_category"] == "Hormones"

    r2 = normalize_record(
        {
            "medicine_id": "1mg_cat_2",
            "medicine_type": "rx",
            "therapeutic_class": "NEURO CNS",
            "drug_category": "NEURO CNS",
        }
    )
    assert r2["therapeutic_class"] == "Neuro CNS"
    assert r2["drug_category"] == "Neuro CNS"

    r3 = normalize_record(
        {
            "medicine_id": "1mg_cat_3",
            "medicine_type": "rx",
            "therapeutic_class": "DERMA",
            "drug_category": "DERMA > Antifungal Dermatological",
        }
    )
    assert r3["therapeutic_class"] == "Derma"
    assert r3["drug_category"] == "Derma > Antifungal Dermatological"

    r4 = normalize_record(
        {
            "medicine_id": "1mg_cat_4",
            "medicine_type": "rx",
            "drug_category": "Other RX",
        }
    )
    assert r4["drug_category"] == "Other RX"


def test_run_dlt_silver_preserves_all_quarantined_rows_across_multiple_hash_chunks(tmp_path):
    records = []
    for i in range(100):
        if i % 10 == 9:
            records.append({"medicine_id": "", "medicineName": f"Invalid Med {i}", "medicine_type": "rx"})
        else:
            records.append({"medicine_id": f"1mg_chunk_{i}", "medicineName": f"Med {i}", "medicine_type": "rx"})

    in_path = tmp_path / "chunked_quarantine.json"
    in_path.write_text(json.dumps(records), encoding="utf-8")
    out_bucket = (tmp_path / "dlt_out").as_uri()

    stats = run_dlt_silver(
        input_path=in_path,
        errors_path=tmp_path / "errs.jsonl",
        dataset_name="pharma",
        hash_chunk_size=10,
        destination=dlt.destinations.filesystem(bucket_url=out_bucket),
        pipelines_dir=str(tmp_path / "dlt"),
        max_error_rate=None,
    )
    assert stats["normalized"] == 90
    assert stats["quarantined"] == 10
    assert stats["dlt_normalized_rows"] == 90
    assert stats["dlt_quarantine_rows"] == 10

    # Verify atomic failure across chunks on truncated JSON
    raw_txt = in_path.read_text(encoding="utf-8")[:-1]
    broken_path = tmp_path / "broken_chunked.json"
    broken_path.write_text(raw_txt, encoding="utf-8")
    broken_bucket = (tmp_path / "dlt_out_broken").as_uri()
    with pytest.raises((PipelineStepFailed, JSONStreamError)) as exc_info:
        run_dlt_silver(
            input_path=broken_path,
            errors_path=tmp_path / "errs_broken.jsonl",
            dataset_name="pharma",
            hash_chunk_size=10,
            destination=dlt.destinations.filesystem(bucket_url=broken_bucket),
            pipelines_dir=str(tmp_path / "dlt_broken"),
        )
    assert "Incomplete JSON array" in str(exc_info.value)
    assert not (tmp_path / "dlt_out_broken" / "pharma" / "medicines").exists()

    # Verify Postgres quarantine_medicines row count == stats["quarantined"] across multiple chunks
    import os
    pg_dsn = os.getenv("TEST_DATABASE_URL") or os.getenv("DATABASE_URL")
    if pg_dsn and "dummy" not in pg_dsn:
        import psycopg

        pg_schema = "test_silver_quarantine_fifo"
        with psycopg.connect(pg_dsn) as conn:
            conn.execute(f"DROP SCHEMA IF EXISTS {pg_schema} CASCADE")
            conn.commit()
        try:
            pg_stats = run_dlt_silver(
                input_path=in_path,
                errors_path=tmp_path / "errs_pg.jsonl",
                dataset_name=pg_schema,
                pg_dsn=pg_dsn,
                hash_chunk_size=10,
                pipelines_dir=str(tmp_path / "dlt_pg"),
                max_error_rate=None,
            )
            assert pg_stats["quarantined"] == 10
            with psycopg.connect(pg_dsn) as conn:
                q_rows = conn.execute(f"SELECT COUNT(*) FROM {pg_schema}.quarantine_medicines").fetchone()[0]
                m_rows = conn.execute(f"SELECT COUNT(*) FROM {pg_schema}.medicines").fetchone()[0]
            assert q_rows == pg_stats["quarantined"] == 10
            assert m_rows == 90
        finally:
            with psycopg.connect(pg_dsn) as conn:
                conn.execute(f"DROP SCHEMA IF EXISTS {pg_schema} CASCADE")
                conn.commit()


def test_failed_load_drops_pending_packages_before_next_partition_and_retry(tmp_path, monkeypatch):
    import os
    import dlt as _dlt

    part_b_recs = [{"medicine_id": f"1mg_b_{i}", "medicineName": f"Med B {i}", "medicine_type": "rx"} for i in range(5)]
    part_c_recs = [{"medicine_id": f"1mg_c_{i}", "medicineName": f"Med C {i}", "medicine_type": "rx"} for i in range(5)]
    path_b = tmp_path / "part_b.json"
    path_c = tmp_path / "part_c.json"
    path_b.write_text(json.dumps(part_b_recs), encoding="utf-8")
    path_c.write_text(json.dumps(part_c_recs), encoding="utf-8")

    shared_dlt_dir = str(tmp_path / "shared_dlt_pipelines")
    pg_dsn = os.getenv("TEST_DATABASE_URL") or os.getenv("DATABASE_URL")
    if pg_dsn and "dummy" in pg_dsn:
        pg_dsn = None

    schema_name = "test_silver_pending_pkg"
    dest = "postgres" if pg_dsn else _dlt.destinations.filesystem(bucket_url=(tmp_path / "fs_out").as_uri())

    if pg_dsn:
        import psycopg

        with psycopg.connect(pg_dsn) as conn:
            conn.execute(f"DROP SCHEMA IF EXISTS {schema_name} CASCADE")
            conn.commit()

    # Simulate outage during dlt load step AFTER extract + normalize staged a pending package for partition B
    real_pipeline_cls = type(_dlt.pipeline(pipeline_name="probe_cls", pipelines_dir=shared_dlt_dir))
    orig_load = real_pipeline_cls.load

    def failing_load_once(self, *args, **kwargs):
        raise RuntimeError("Simulated database outage during load")

    monkeypatch.setattr(real_pipeline_cls, "load", failing_load_once)
    with pytest.raises(RuntimeError, match="Simulated database outage"):
        run_dlt_silver(
            input_path=path_b,
            errors_path=tmp_path / "errs_b.jsonl",
            dataset_name=schema_name,
            pg_dsn=pg_dsn,
            destination=dest,
            pipelines_dir=shared_dlt_dir,
        )

    # Restore healthy load and run partition C in the same shared pipelines_dir
    monkeypatch.setattr(real_pipeline_cls, "load", orig_load)
    stats_c = run_dlt_silver(
        input_path=path_c,
        errors_path=tmp_path / "errs_c.jsonl",
        dataset_name=schema_name,
        pg_dsn=pg_dsn,
        destination=dest,
        pipelines_dir=shared_dlt_dir,
    )
    assert stats_c["normalized"] == 5
    assert stats_c["submitted"] == 5
    assert stats_c["dlt_normalized_rows"] == 5
    assert stats_c["deferred_pending_sources"] == [str(path_b)]

    pending = list_pending_sources(shared_dlt_dir)
    assert len(pending) == 1
    assert pending[0]["source_key"] == str(path_b)
    assert pending[0]["status"] == "deferred"
    assert pending[0]["stashed_dirs"] and Path(pending[0]["stashed_dirs"][0]).exists()

    with pytest.raises(ValueError):
        abort_pending_source(shared_dlt_dir)

    try:
        if pg_dsn:
            with psycopg.connect(pg_dsn) as conn:
                ids_after_c = {
                    r[0] for r in conn.execute(f"SELECT medicine_id FROM {schema_name}.medicines").fetchall()
                }
            assert ids_after_c == {f"1mg_c_{i}" for i in range(5)}

        # Recover deferred partition B deliberately from originating-source registry
        recovered = recover_pending_source(
            shared_dlt_dir,
            source_key=str(path_b),
            pg_dsn=pg_dsn,
            destination=dest,
        )
        assert len(recovered) == 1
        stats_b_retry = recovered[0]
        assert stats_b_retry["normalized"] == 5
        assert stats_b_retry["submitted"] == 5
        assert list_pending_sources(shared_dlt_dir) == []

        if pg_dsn:
            with psycopg.connect(pg_dsn) as conn:
                ids_after_retry = {
                    r[0] for r in conn.execute(f"SELECT medicine_id FROM {schema_name}.medicines").fetchall()
                }
            assert ids_after_retry == {f"1mg_b_{i}" for i in range(5)} | {f"1mg_c_{i}" for i in range(5)}

        # Verify deliberate per-source abort leaves other pending sources untouched
        path_d = tmp_path / "part_d.json"
        path_d.write_text(
            json.dumps([{"medicine_id": "1mg_d_0", "medicineName": "Med D", "medicine_type": "rx"}]),
            encoding="utf-8",
        )
        monkeypatch.setattr(real_pipeline_cls, "load", failing_load_once)
        with pytest.raises(RuntimeError, match="Simulated database outage"):
            run_dlt_silver(
                input_path=path_d,
                errors_path=tmp_path / "errs_d.jsonl",
                dataset_name=schema_name,
                pg_dsn=pg_dsn,
                destination=dest,
                pipelines_dir=shared_dlt_dir,
            )
        monkeypatch.setattr(real_pipeline_cls, "load", orig_load)
        assert [p["source_key"] for p in list_pending_sources(shared_dlt_dir)] == [str(path_d)]
        assert abort_pending_source(shared_dlt_dir, source_key=str(path_d)) == 1
        assert list_pending_sources(shared_dlt_dir) == []
    finally:
        if pg_dsn:
            with psycopg.connect(pg_dsn) as conn:
                conn.execute(f"DROP SCHEMA IF EXISTS {schema_name} CASCADE")
                conn.commit()


def test_shared_error_log_appends_without_overwriting_and_isolates_quarantine_staging(tmp_path):
    part1 = tmp_path / "part_01.json"
    part2 = tmp_path / "part_02.json"
    part1.write_text(
        json.dumps([{"medicine_id": "1mg_ok_1"}, {"medicine_id": "", "medicineName": "Bad 1"}]),
        encoding="utf-8",
    )
    part2.write_text(
        json.dumps([{"medicine_id": "1mg_ok_2"}, {"medicine_id": "", "medicineName": "Bad 2"}]),
        encoding="utf-8",
    )

    shared_err_log = tmp_path / "shared_errors.jsonl"
    out_bucket = (tmp_path / "dlt_out").as_uri()

    s1 = run_dlt_silver(
        input_path=part1,
        errors_path=shared_err_log,
        destination=dlt.destinations.filesystem(bucket_url=out_bucket),
        pipelines_dir=str(tmp_path / "p1"),
        max_error_rate=None,
    )
    s2 = run_dlt_silver(
        input_path=part2,
        errors_path=shared_err_log,
        destination=dlt.destinations.filesystem(bucket_url=out_bucket),
        pipelines_dir=str(tmp_path / "p2"),
        max_error_rate=None,
    )

    assert s1["quarantined"] == 1 and s1["dlt_quarantine_rows"] == 1
    assert s2["quarantined"] == 1 and s2["dlt_quarantine_rows"] == 1
    logged = [json.loads(line) for line in shared_err_log.read_text(encoding="utf-8").splitlines() if line]
    assert len(logged) == 2
    assert {row["source_key"] for row in logged} == {str(part1), str(part2)}


def test_cli_skips_placeholder_r2_and_honors_no_verify_images(monkeypatch, tmp_path):
    import sys

    import silver.dlt_loader as loader_mod

    captured: list[dict] = []

    def _fake_run(**kwargs):
        captured.append(kwargs)
        return {}

    monkeypatch.setattr(loader_mod, "run_dlt_silver", _fake_run)
    monkeypatch.setenv("R2_BUCKET_NAME", "your_r2_bucket_name")
    monkeypatch.setenv("R2_ENDPOINT_URL", "https://your_cloudflare_account_id.r2.cloudflarestorage.com")
    monkeypatch.setattr(sys, "argv", ["silver.dlt_loader", "--input", str(tmp_path / "data.json")])
    loader_mod.main()
    assert captured[-1]["s3_bucket"] is None
    assert captured[-1]["s3_image_prefix"] is None

    monkeypatch.setenv("R2_BUCKET_NAME", "real-bucket")
    monkeypatch.setenv("R2_ENDPOINT_URL", "https://realaccount.r2.cloudflarestorage.com")
    monkeypatch.setattr(sys, "argv", ["silver.dlt_loader", "--input", str(tmp_path / "data.json"), "--no-verify-images"])
    loader_mod.main()
    assert captured[-1]["s3_image_prefix"] is None


def test_pack_unit_normalization_collapses_plurals_and_release_suffixes():
    from silver.normalize import NormalizedMedicine

    cases = {
        "tablets": "tablet",
        "Tablet": "tablet",
        "tablet dt": "tablet",
        "tablet sr": "tablet",
        "tablet md": "tablet",
        "Tablet pr": "tablet",
        "tablet er": "tablet",
        "capsules": "capsule",
        "Capsule": "capsule",
        "capsule sr": "capsule",
        "capsule pr": "capsule",
        "soft gelatin capsules": "capsule",
        "suppositories": "suppository",
        "ml Injection": "ml",
        "gm Cream": "gm",
        "Powder for Injection": "powder for injection",
    }
    for raw, expected in cases.items():
        m = NormalizedMedicine.model_validate({"medicine_id": "1mg_unit", "pack_unit": raw})
        assert m.pack_unit == expected, f"{raw!r} -> {m.pack_unit!r} != {expected!r}"



