"""Tests for Item 6 schema coverage reporting and non-blocking missing external/workflow [M] fields."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import psycopg
import pytest

from silver.coverage import compute_silver_coverage, format_coverage_report, load_schema_fields
from silver.dlt_loader import run_dlt_silver
from silver.normalize import normalize_record

EXTERNAL_WORKFLOW_MANDATORY_10 = {
    "schedule_classification",
    "schedule_type",
    "is_controlled_substance",
    "drug_approval_status",
    "contraindications",
    "disease_interactions",
    "allergy_warnings",
    "contraindicated_combinations",
    "verification_status",
    "approval_status",
}


def _live_pg_dsn() -> str | None:
    return os.getenv("TEST_DATABASE_URL") or os.getenv("DATABASE_URL") or os.getenv("DESTINATION__POSTGRES__CREDENTIALS")


def test_schema_yaml_tags_sources_and_non_rejection_of_missing_external_m_fields():
    fields = load_schema_fields(Path("schema/medicine_schema.yaml"))
    by_name = {f["name"]: f for f in fields}

    assert len(fields) >= 90
    assert {f["tag"] for f in fields} == {"M", "R", "O"}
    assert {f["source"] for f in fields} == {"scraped", "external", "workflow"}

    for fname in EXTERNAL_WORKFLOW_MANDATORY_10:
        assert fname in by_name
        assert by_name[fname]["tag"] == "M"
        assert by_name[fname]["source"] in {"external", "workflow"}

    # Missing external/workflow [M] fields must NEVER reject valid scraped records
    minimal_rec = {
        "medicine_id": "1mg_cov_1",
        "medicineName": "Dolo 650 Tablet",
        "medicine_type": "rx",
        "source_url": "https://www.1mg.com/drugs/dolo-650-74467",
        "extracted_at": "2026-03-20T10:00:00Z",
    }
    norm = normalize_record(minimal_rec)
    assert norm["medicine_id"] == "1mg_cov_1"


@pytest.mark.skipif(not _live_pg_dsn(), reason="Set TEST_DATABASE_URL or DATABASE_URL for live Postgres tests")
def test_silver_coverage_cli_and_scraped_only_mandatory_failure(tmp_path):
    dsn = _live_pg_dsn()
    assert dsn is not None
    silver_schema = "test_silver_coverage"

    sample_path = Path("output/1mg_data.json")
    src_records = json.loads(sample_path.read_text(encoding="utf-8"))[:20]
    tmp_json = tmp_path / "sample20.json"
    tmp_json.write_text(json.dumps(src_records), encoding="utf-8")

    with psycopg.connect(dsn) as conn:
        conn.execute(f"DROP SCHEMA IF EXISTS {silver_schema} CASCADE")
        conn.commit()

    try:
        run_dlt_silver(
            input_path=tmp_json,
            errors_path=tmp_path / "errs.jsonl",
            dataset_name=silver_schema,
            pg_dsn=dsn,
            pipelines_dir=str(tmp_path / "dlt"),
        )

        report = compute_silver_coverage(dsn, silver_schema=silver_schema)
        assert report["total_medicines"] == 20
        assert report["passed"] is True, f"Unexpected coverage failure: {report['failures']}"
        rendered = format_coverage_report(report)
        assert "[M] Mandatory" in rendered
        assert "[R] Recommended" in rendered
        assert "[O] Optional" in rendered

        # External/workflow [M] fields have 0/20 filled in Silver but still pass cleanly
        by_name = {f["name"]: f for f in report["fields"]}
        for fname in EXTERNAL_WORKFLOW_MANDATORY_10:
            assert by_name[fname]["filled"] == 0
            assert by_name[fname]["failed"] is False

        # Scraped [M] field with 0 filled must FAIL
        bad_schema_yaml = tmp_path / "bad_schema.yaml"
        bad_schema_yaml.write_text(
            "\n".join(
                [
                    "sections:",
                    "  TEST:",
                    "    - {name: medicine_id, tag: M, source: scraped}",
                    "    - {name: missing_scraped_mandatory_col, tag: M, source: scraped}",
                    "    - {name: schedule_classification, tag: M, source: external}",
                    "    - {name: approval_status, tag: M, source: workflow}",
                ]
            ),
            encoding="utf-8",
        )
        bad_report = compute_silver_coverage(dsn, silver_schema=silver_schema, schema_path=bad_schema_yaml)
        assert bad_report["passed"] is False
        assert len(bad_report["failures"]) == 1
        assert "missing_scraped_mandatory_col" in bad_report["failures"][0]

        # CLI smoke test (`python -m silver.coverage`)
        proc = subprocess.run(
            [sys.executable, "-m", "silver.coverage", "--pg-dsn", dsn, "--silver-schema", silver_schema],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr
        assert "PASSED" in proc.stdout

        proc_fail = subprocess.run(
            [
                sys.executable,
                "-m",
                "silver.coverage",
                "--pg-dsn",
                dsn,
                "--silver-schema",
                silver_schema,
                "--schema-path",
                str(bad_schema_yaml),
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc_fail.returncode == 1
        assert "FAILED" in proc_fail.stdout
    finally:
        with psycopg.connect(dsn) as conn:
            conn.execute(f"DROP SCHEMA IF EXISTS {silver_schema} CASCADE")
            conn.commit()
