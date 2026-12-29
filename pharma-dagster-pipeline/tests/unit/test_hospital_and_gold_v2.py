"""Unit tests for Hospital Bronze/Silver, ABDM Silver, and Gold v2 migrations/helpers."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from bronze.hospital_ingest import iter_hospital_raw_records, upload_hospital_raw_to_r2
from gold.build_tables_v2 import _base_substance, _extract_abdm_strengths, _form_family, _release_tag
from gold.migrate import list_migration_files
from silver.hospital_normalize import normalize_hospital_record


def test_hospital_bronze_csv_and_r2_upload(tmp_path: Path) -> None:
    csv_file = tmp_path / "hosp_a.csv"
    csv_file.write_text(
        "local_drug_code,local_name,generic_name,strength,dose_form,mrp,stock_qty,aliases\n"
        "HOSP-A-456,Dolo 650 Tab,Paracetamol,650 mg,Tablet,30.50,120,Dolo|Paracetamol 650\n",
        encoding="utf-8",
    )
    rows = list(iter_hospital_raw_records(csv_file))
    assert len(rows) == 1
    assert rows[0]["local_drug_code"] == "HOSP-A-456"

    s3 = MagicMock()
    res = upload_hospital_raw_to_r2(csv_file, tenant_code="hospital-a", bucket="pharma-raw", s3_client=s3)
    assert res["key"].startswith("hospital/raw/hospital-a/")
    assert res["uri"] == f"s3://pharma-raw/{res['key']}"
    s3.upload_file.assert_called_once()


def test_hospital_silver_normalizes_and_validates() -> None:
    norm = normalize_hospital_record(
        {
            "local_drug_code": "HOSP-A-456",
            "local_name": "Baclodap 10mg Tablet",
            "generic_name": "Baclofen",
            "strength": "10 mg",
            "dose_form": "Tablet",
            "formulary_status": "preferred",
            "mrp": "84.38",
            "contract_price": "70.00",
            "stock_qty": "40",
            "abdm_generic_sctid": "330116003",
            "tata_1mg_id": "1mg_drug_557944",
            "aliases": "Baclodap|Baclofen 10",
        },
        default_tenant_id="11111111-1111-1111-1111-111111111111",
    )
    assert norm["local_drug_code"] == "HOSP-A-456"
    assert norm["strength_mg"] == 10.0
    assert norm["abdm_generic_sctid"] == 330116003
    assert norm["tata_1mg_id"] == "1mg_drug_557944"
    assert norm["aliases"] == ["Baclodap", "Baclofen 10"]
    assert norm["raw_hash"] and norm["row_hash"]

    with pytest.raises(ValueError, match="negative"):
        normalize_hospital_record(
            {"local_drug_code": "HOSP-A-1", "local_name": "Test", "mrp": -5},
            default_tenant_id="11111111-1111-1111-1111-111111111111",
        )

    # Multi-salt and zero-strength hospital rows must not raise KeyError
    combo = normalize_hospital_record(
        {"local_drug_code": "HOSP-A-789", "local_name": "Ibuprofen 400 mg + Paracetamol 325 mg Tablet"},
        default_tenant_id="11111111-1111-1111-1111-111111111111",
    )
    assert combo["formulary_status"] == "active"
    assert combo["strength_mg"] is None

    no_strength = normalize_hospital_record(
        {"local_drug_code": "HOSP-A-000", "local_name": "Normal Saline IV Bottle", "formulary_status": "preferred"},
        default_tenant_id="11111111-1111-1111-1111-111111111111",
    )
    assert no_strength["formulary_status"] == "active"
    assert no_strength["strength_raw"] is None


def test_gold_v2_migrations_and_matching_helpers() -> None:
    v2_files = [p.name for p in list_migration_files(version="v2")]
    assert len(v2_files) == 8
    assert v2_files[0].startswith("0005_")
    assert v2_files[-1].startswith("0012_")
    assert len(list_migration_files(version="all")) == 12

    assert _base_substance("Paracetamol IP") == "paracetamol"
    assert _form_family("Oral Tablet") == "tablet"
    assert _release_tag("Sustained-Release Tablet") == "sr"
    assert _extract_abdm_strengths("Paracetamol 650 mg oral tablet") == [(650.0, "mg")]


def test_hospital_loader_uses_dlt_pipeline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import silver.hospital_loader as hl

    csv_file = tmp_path / "hosp_a.csv"
    csv_file.write_text(
        "local_drug_code,local_name,generic_name,strength,dose_form,mrp,stock_qty\n"
        "HOSP-A-456,Dolo 650 Tab,Paracetamol,650 mg,Tablet,30.50,120\n",
        encoding="utf-8",
    )

    fake_lock = MagicMock()
    fake_lock.__enter__ = MagicMock(return_value=fake_lock)
    fake_lock.__exit__ = MagicMock(return_value=False)
    monkeypatch.setattr(hl, "_SilverDb", MagicMock(return_value=fake_lock))

    fake_pipeline = MagicMock()
    fake_dlt_pipeline = MagicMock(return_value=fake_pipeline)
    monkeypatch.setattr(hl.dlt, "pipeline", fake_dlt_pipeline)

    stats = hl.run_hospital_silver(
        file_path=csv_file,
        tenant_id="11111111-1111-1111-1111-111111111111",
        tenant_code="hospital-a",
        tenant_name="Hospital A Demo",
        pg_dsn="postgresql://user:pass@localhost:5432/testdb",
    )
    assert stats["valid_records"] == 1
    assert stats["quarantined"] == 0
    fake_dlt_pipeline.assert_called_once()
    fake_pipeline.run.assert_called_once()
    fake_pipeline.run.return_value.raise_on_failed_jobs.assert_called_once()


def test_abdm_dlt_builds_10_dlt_resources() -> None:
    from silver.abdm_dlt import _make_abdm_resources

    resources = _make_abdm_resources(
        dose_forms=[{"sctid": 1, "name": "Tablet", "raw_hash": "a", "row_hash": "b"}],
        routes=[{"sctid": 2, "name": "Oral", "raw_hash": "a", "row_hash": "b"}],
        brand_families=[{"abdm_product_sctid": 3, "family_name": "Dolo", "raw_hash": "a", "row_hash": "b"}],
        suppliers=[{"abdm_supplier_sctid": 4, "party_name": "Micro", "normalized_slug": "micro", "country": "IN", "raw_hash": "a", "row_hash": "b"}],
        substances=[{"snomed_sctid": 5, "ingredient_name": "Paracetamol", "ingredient_slug": "paracetamol", "raw_hash": "a", "row_hash": "b"}],
        clinical_drugs=[{"abdm_generic_sctid": 6, "canonical_name": "Paracetamol 650 mg", "raw_hash": "a", "row_hash": "b"}],
        cd_ingredients=[{"abdm_generic_sctid": 6, "substance_sctid": 5, "ingredient_order": 1, "ingredient_name": "Paracetamol"}],
        cd_routes=[{"abdm_generic_sctid": 6, "route_sctid": 2}],
        branded_drugs=[{"abdm_brand_sctid": 7, "brand_drug_name": "Dolo 650", "abdm_generic_sctid": 6, "raw_hash": "a", "row_hash": "b"}],
        presentations=[{"abdm_brand_sctid": 7, "abdm_generic_sctid": 6, "presentation_name": "Dolo 650", "raw_hash": "a", "row_hash": "b"}],
        quarantine=[],
    )
    assert len(resources) == 10
    assert [r.name for r in resources] == [
        "abdm_dose_forms",
        "abdm_routes",
        "abdm_brand_families",
        "abdm_suppliers",
        "abdm_substances",
        "abdm_clinical_drugs",
        "abdm_clinical_drug_ingredients",
        "abdm_clinical_drug_routes",
        "abdm_branded_drugs",
        "abdm_presentations",
    ]
