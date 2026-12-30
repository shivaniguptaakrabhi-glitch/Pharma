"""Unit tests for Hospital Bronze/Silver, ABDM Silver, and Gold v2 migrations/helpers."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from bronze.hospital.hospital_ingest import iter_hospital_raw_records, upload_hospital_raw_to_r2
from gold.builders.build_tables_v2 import _base_substance, _extract_abdm_strengths, _form_family, _release_tag
from gold.ops.migrate import list_migration_files
from silver.normalization.hospital_normalize import normalize_hospital_record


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


def test_hospital_bronze_auto_detects_json_and_jsonl(tmp_path: Path) -> None:
    jsonl_as_json = tmp_path / "data.json"
    jsonl_as_json.write_text('{"local_drug_code": "A1"}\n{"local_drug_code": "A2"}\n', encoding="utf-8")
    assert [r["local_drug_code"] for r in iter_hospital_raw_records(jsonl_as_json)] == ["A1", "A2"]

    array_as_jsonl = tmp_path / "data.jsonl"
    array_as_jsonl.write_text('[{"local_drug_code": "B1"}, {"local_drug_code": "B2"}]', encoding="utf-8")
    assert [r["local_drug_code"] for r in iter_hospital_raw_records(array_as_jsonl)] == ["B1", "B2"]

    wrapped_json = tmp_path / "wrapped.json"
    wrapped_json.write_text('{\n  "items": [\n    {"local_drug_code": "C1"}\n  ]\n}', encoding="utf-8")
    assert [r["local_drug_code"] for r in iter_hospital_raw_records(wrapped_json)] == ["C1"]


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

    # Zero contract_price must not fall back to mrp
    zero_cp = normalize_hospital_record(
        {"local_drug_code": "HOSP-A-001", "local_name": "Free Sample", "mrp": 100, "contract_price": 0},
        default_tenant_id="11111111-1111-1111-1111-111111111111",
    )
    assert zero_cp["contract_price"] == 0.0

    # Fractional stock_qty must be rejected rather than truncated
    with pytest.raises(ValueError, match="Fractional"):
        normalize_hospital_record(
            {"local_drug_code": "HOSP-A-002", "local_name": "Test", "stock_qty": 10.5},
            default_tenant_id="11111111-1111-1111-1111-111111111111",
        )


def test_gold_v2_migrations_and_matching_helpers() -> None:
    v2_files = [p.name for p in list_migration_files(version="v2")]
    assert len(v2_files) == 11
    assert v2_files[0].startswith("0005_")
    assert v2_files[-1].startswith("0015_")
    assert len(list_migration_files(version="all")) == 15

    assert _base_substance("Paracetamol IP") == "paracetamol"
    assert _form_family("Oral Tablet") == "tablet"
    assert _release_tag("Sustained-Release Tablet") == "sr"
    assert _extract_abdm_strengths("Paracetamol 650 mg oral tablet") == [(650.0, "mg")]


def test_hospital_loader_uses_dlt_pipeline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import silver.dlt.hospital_loader as hl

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
    fake_run_result = MagicMock()

    def _consume_resources(resources: list, **_kwargs: object) -> MagicMock:
        for res in resources:
            list(res)
        return fake_run_result

    fake_pipeline.run.side_effect = _consume_resources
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
    fake_run_result.raise_on_failed_jobs.assert_called_once()


def test_abdm_normalize_extracts_single_and_combo_strengths() -> None:
    from decimal import Decimal
    from silver.normalization.abdm_normalize import normalize_clinical_drug

    drug1, ings1, _ = normalize_clinical_drug(
        {"id": "370151002", "name": "Acetaminophen 650 mg oral tablet"},
        substance_names=["Acetaminophen"],
        substance_ids=[387517004],
        route_ids=[26643006],
    )
    assert drug1["salt_composition_display"] == "Acetaminophen (650 mg)"
    assert ings1[0]["strength_raw"] == "650 mg"
    assert ings1[0]["strength_value"] == Decimal("650")
    assert ings1[0]["strength_unit"] == "mg"
    assert ings1[0]["strength_mg"] == Decimal("650")

    drug2, ings2, _ = normalize_clinical_drug(
        {"id": "5891000189107", "name": "Acetaminophen 125 mg/5 mL and Mefenamic acid 50 mg/5 mL oral syrup"},
        substance_names=["Acetaminophen", "Mefenamic acid"],
        substance_ids=[387517004, 387185008],
        route_ids=[26643006],
    )
    assert ings2[0]["denominator_value"] == Decimal("5")
    assert ings2[0]["denominator_unit"] == "ml"

    # Implicit /1 ml concentration and spelled-out milligram/microgram units
    _, ings3, _ = normalize_clinical_drug(
        {"id": "5891000189108", "name": "Paracetamol 125 mg/ml oral solution"},
        substance_names=["Paracetamol"],
        substance_ids=[387517004],
        route_ids=[26643006],
    )
    assert ings3[0]["strength_value"] == Decimal("125")
    assert ings3[0]["strength_unit"] == "mg"
    assert ings3[0]["denominator_value"] == Decimal("1")
    assert ings3[0]["denominator_unit"] == "ml"
    assert ings3[0]["strength_mg"] is None

    _, ings4, _ = normalize_clinical_drug(
        {"id": "5891000189109", "name": "Folic acid 500 microgram and Ascorbic acid 100 milligram tablet"},
        substance_names=["Folic acid", "Ascorbic acid"],
        substance_ids=[63718003, 43706004],
        route_ids=[26643006],
    )
    assert ings4[0]["strength_value"] == Decimal("500")
    assert ings4[0]["strength_unit"] == "mcg"
    assert ings4[1]["strength_value"] == Decimal("100")
    assert ings4[1]["strength_unit"] == "mg"
    assert drug2["salt_composition_display"] == "Acetaminophen (125 mg/5 mL) + Mefenamic acid (50 mg/5 mL)"
    assert ings2[0]["strength_value"] == Decimal("125")
    assert ings2[0]["denominator_value"] == Decimal("5")
    assert ings2[1]["strength_value"] == Decimal("50")
    assert ings2[1]["strength_mg"] is None


def test_abdm_dlt_builds_10_dlt_resources() -> None:
    from silver.dlt.abdm_dlt import _make_abdm_resources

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


def test_abdm_and_hospital_r2_download_helpers(tmp_path: Path) -> None:
    from bronze.abdm.abdm_r2upload import download_abdm_raw_from_r2
    from bronze.hospital.hospital_ingest import download_hospital_raw_from_r2

    s3 = MagicMock()
    paginator = MagicMock()
    paginator.paginate.return_value = [
        {"Contents": [{"Key": "abdm/raw/SubstanceMaster.txt"}, {"Key": "abdm/raw/schema.sql"}]}
    ]
    s3.get_paginator.return_value = paginator

    dest = download_abdm_raw_from_r2(tmp_path / "abdm", bucket="pharma-raw", s3_client=s3)
    assert dest == tmp_path / "abdm"
    assert s3.download_file.call_count == 2

    hosp_dest = download_hospital_raw_from_r2(
        "hospital/raw/hospital-a/abc_hosp.csv",
        tmp_path / "hosp.csv",
        bucket="pharma-raw",
        s3_client=s3,
    )
    assert hosp_dest == tmp_path / "hosp.csv"
    assert s3.download_file.call_count == 3


def test_abdm_silver_reads_tsv_directly_into_dlt_without_postgres_bronze(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import silver.dlt.abdm_dlt as ad

    abdm_dir = tmp_path / "abdm_raw"
    abdm_dir.mkdir()
    (abdm_dir / "DrugFormMaster.txt").write_text("id\tname\n421026006\tOral tablet\n", encoding="utf-8")
    (abdm_dir / "RouteOfAdministrationMaster.txt").write_text("id\tname\n26643006\tOral route\n", encoding="utf-8")
    (abdm_dir / "ProductMaster.txt").write_text("id\tname\n900001001\tDolo\n", encoding="utf-8")
    (abdm_dir / "SupplierMaster.txt").write_text("id\tname\tcountry\n800001001\tMicro Labs\tIndia\n", encoding="utf-8")
    (abdm_dir / "SubstanceMaster.txt").write_text(
        "id\tname\tcas\tunii\tdesc\tmw\ttox\tsmiles\tinchi\tiupac\tformula\tdate\n"
        "387517004\tParacetamol\t\t\t\t\t\t\t\t\t\t20260101\n",
        encoding="utf-8",
    )
    (abdm_dir / "GenericMaster.txt").write_text(
        "id\tname\tsubs\troutes\tdf\trole\tind\tcontra\tddi\tcls\tsrc\tdate\n"
        "322236009\tParacetamol 650 mg oral tablet\t387517004\t26643006\t421026006\t\t\t\t\t\t\t20260101\n",
        encoding="utf-8",
    )
    (abdm_dir / "BrandMaster.txt").write_text(
        "id\tname\tprod\tsup\tgen\tlic\tstat\texcip\tdate\n"
        "700001001\tDolo 650 Tablet (15)\t900001001\t800001001\t322236009\t\t\t\t20260101\n",
        encoding="utf-8",
    )

    fake_lock = MagicMock()
    fake_lock.__enter__ = MagicMock(return_value=fake_lock)
    fake_lock.__exit__ = MagicMock(return_value=False)
    monkeypatch.setattr(ad, "_SilverDb", MagicMock(return_value=fake_lock))

    fake_pipeline = MagicMock()
    fake_run_result = MagicMock()

    def _consume_abdm(resources: list, **_kwargs: object) -> MagicMock:
        for res in resources:
            list(res)
        return fake_run_result

    fake_pipeline.run.side_effect = _consume_abdm
    monkeypatch.setattr(ad.dlt, "pipeline", MagicMock(return_value=fake_pipeline))

    stats = ad.run_abdm_silver(
        pg_dsn="postgresql://user:pass@localhost:5432/testdb",
        data_dir=abdm_dir,
        use_r2_source=False,
    )
    assert stats["records_read"] == 7
    assert stats["quarantined"] == 0
    assert stats["counts"]["presentations"] == 1
    fake_pipeline.run.assert_called_once()
    fake_run_result.raise_on_failed_jobs.assert_called_once()
