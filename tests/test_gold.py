"""Gold 10-table migrations, completeness gate, child reconciliation, queries, and checks."""

import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import psycopg
import pytest

from gold.build_tables import (
    GOLD_BUSINESS_TABLES,
    check_gold_child_integrity,
    check_gold_integrity,
    ensure_api_readonly_role,
    sync_all_gold_tables,
    sync_gold_child_tables,
    sync_gold_medicines,
)
from gold.migrate import apply_migrations, list_migration_files, render_migration_sql
from gold.queries import decode_cursor, encode_cursor, get_medicine_by_id, get_medicine_by_uuid, search_medicines
from silver.dlt_loader import run_dlt_silver


class _FakeCursor:
    def __init__(self, state: dict):
        self.state = state
        self._result_one = None
        self._result_all = []
        self.rowcount = 0

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, query, params=None):
        q_str = query.as_string(None) if hasattr(query, "as_string") else str(query)
        self.state["queries"].append(q_str)
        self.rowcount = 0

        if "FROM information_schema.columns" in q_str:
            table_name = params[1]
            self._result_all = [(c,) for c in self.state["silver_columns"].get(table_name, [])]
            return

        if "FROM information_schema.tables" in q_str and "table_type = 'BASE TABLE'" in q_str:
            self._result_all = [(t,) for t in self.state["gold_tables"]]
            return

        if "SELECT version, checksum FROM" in q_str:
            self._result_all = list(self.state["applied_migrations"].items())
            return

        if "INSERT INTO" in q_str and "schema_migrations" in q_str:
            version, checksum = params
            self.state["applied_migrations"][version] = checksum
            self.rowcount = 1
            return

        if "FROM pg_roles" in q_str:
            self._result_one = (1,) if self.state.get("role_exists", True) else None
            return

        if "ON CONFLICT (medicine_uuid) DO UPDATE" in q_str and ".medicines" in q_str:
            src = self.state["silver_rows"]
            prev = self.state["gold_rows"]
            inserted = max(0, src - prev)
            updated = self.state.get("pending_updates", 0)
            self.state["pending_updates"] = 0
            self.state["gold_rows"] = src
            self.state["med_sync_count"] += 1
            self._result_one = (src, inserted, updated)
            return

        if "ON CONFLICT (" in q_str and "DO UPDATE" in q_str:
            for tbl in GOLD_BUSINESS_TABLES[1:]:
                if tbl in q_str:
                    src = self.state["silver_rows"]
                    prev = self.state["child_rows"].get(tbl, 0)
                    inserted = max(0, src - prev)
                    self.state["child_rows"][tbl] = src
                    self._result_one = (inserted, 0, 0)
                    return

        if "AS silver_child_cnt" in q_str:
            cnt = self.state["silver_rows"]
            self._result_one = (cnt, cnt)
            return

        if "AS order_mismatch_cnt" in q_str or "AS dup_safety_topics" in q_str:
            self._result_one = (0,)
            return

        if (
            "AS expected_safety_cnt" in q_str
            or "AS expected_images_cnt" in q_str
            or "AS expected_parties_cnt" in q_str
        ):
            cnt = self.state["silver_rows"]
            self._result_one = (cnt, cnt)
            return

        if "SELECT COUNT(*) FROM" in q_str:
            for tbl in GOLD_BUSINESS_TABLES[1:]:
                if tbl in q_str:
                    self._result_one = (self.state["child_rows"].get(tbl, 0),)
                    return
            if ".medicines" in q_str:
                self._result_one = (
                    self.state["silver_rows"] if '"pharma"' in q_str or "pharma" in q_str else self.state["gold_rows"],
                )
                return

        if "DELETE FROM" in q_str and ".medicines g" in q_str:
            self.rowcount = self.state.get("pending_deletes", 0)
            return

        if "SELECT COUNT(*), COUNT(DISTINCT medicine_id) FROM" in q_str:
            cnt = self.state["silver_rows"]
            self._result_one = (cnt, cnt)
            return

        if "AS bad_mrp_count" in q_str:
            self._result_one = self.state["integrity_row"]
            return

        self._result_one = None
        self._result_all = []

    def fetchone(self):
        return self._result_one

    def fetchall(self):
        return self._result_all


class _FakeConnection:
    def __init__(self, state: dict):
        self.state = state

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def cursor(self):
        return _FakeCursor(self.state)

    def commit(self):
        self.state["commits"] += 1


def _make_state(silver_rows=10, integrity_row=None, gold_tables=None):
    return {
        "silver_rows": silver_rows,
        "gold_rows": 0,
        "child_rows": {},
        "med_sync_count": 0,
        "pending_updates": 0,
        "pending_deletes": 0,
        "applied_migrations": {},
        "commits": 0,
        "queries": [],
        "role_exists": True,
        "gold_tables": list(GOLD_BUSINESS_TABLES) if gold_tables is None else gold_tables,
        "silver_columns": {
            "medicines": [
                "_dlt_id",
                "medicine_id",
                "medicine_name",
                "medicine_type",
                "salt_composition",
                "mrp",
                "price_per_unit",
                "product_image_url",
                "image_s3_key",
                "source_url",
                "extracted_at",
                "safety_advise",
                "lactation_interaction",
                "manufacturers",
                "manufacturer_id",
                "marketer_name",
                "use_of",
                "custom_evolved_col",
            ],
            "medicines__ingredients": [
                "_dlt_id",
                "_dlt_parent_id",
                "_dlt_list_idx",
                "ingredient_name",
                "ingredient_slug",
                "ingredient_strength_raw",
                "strength_value",
                "strength_unit",
                "strength_mg",
                "cas_number",
            ],
            "medicines__use_of": ["_dlt_id", "_dlt_parent_id", "_dlt_list_idx", "value"],
            "medicines__warnings_and_precautions": ["_dlt_id", "_dlt_parent_id", "_dlt_list_idx", "value"],
            "medicines__common_side_effect": ["_dlt_id", "_dlt_parent_id", "_dlt_list_idx", "value"],
            "medicines__drug_drug_interactions": ["_dlt_id", "_dlt_parent_id", "_dlt_list_idx", "drug", "severity", "route", "effect", "advice", "extra_ref"],
            "medicines__food_interactions": ["_dlt_id", "_dlt_parent_id", "_dlt_list_idx", "factor", "severity", "effect", "advice"],
            "medicines__product_images": ["_dlt_id", "_dlt_parent_id", "_dlt_list_idx", "value"],
        },
        "integrity_row": integrity_row
        or (silver_rows, silver_rows, 0, 0, 0, 0, silver_rows, 0, 0, 0, 0),
    }


def test_migrations_include_exact_10_gold_tables_and_enforce_checksum(tmp_path):
    files = list_migration_files()
    assert [p.name for p in files] == [
        "0001_initial_gold_schema.sql",
        "0002_add_gold_uuid.sql",
        "0003_normalized_10_gold_tables.sql",
        "0004_add_image_storage_url.sql",
    ]
    sql_0003 = files[2].read_text(encoding="utf-8")
    for tbl in GOLD_BUSINESS_TABLES:
        assert f"CREATE TABLE IF NOT EXISTS gold.{tbl}" in sql_0003
    assert "CREATE OR REPLACE VIEW gold.api_medicines" in sql_0003
    assert "CREATE OR REPLACE VIEW gold.medicine_substitutes" in sql_0003
    assert "medicine_uuid UUID PRIMARY KEY" in sql_0003
    assert "REFERENCES gold.medicines (medicine_uuid) ON DELETE CASCADE" in sql_0003
    assert "additional_data JSONB" in sql_0003

    rendered = render_migration_sql(sql_0003, "custom_gold")
    assert "schemaname = 'custom_gold'" in rendered
    assert "custom_gold.medicines" in rendered
    assert "custom_gold.medicine_parties" in rendered

    mig_file = tmp_path / "0001_test.sql"
    mig_file.write_text("CREATE TABLE IF NOT EXISTS gold.t (id TEXT PRIMARY KEY);", encoding="utf-8")
    state = _make_state()
    with patch("gold.migrate.psycopg.connect", side_effect=lambda dsn: _FakeConnection(state)):
        first = apply_migrations("postgresql://unused", migrations_dir=tmp_path)
        second = apply_migrations("postgresql://unused", migrations_dir=tmp_path)
    assert first["applied"] == ["0001_test"]
    assert second["skipped"] == ["0001_test"]

    mig_file.write_text("CREATE TABLE IF NOT EXISTS gold.t (id INT PRIMARY KEY);", encoding="utf-8")
    with patch("gold.migrate.psycopg.connect", side_effect=lambda dsn: _FakeConnection(state)):
        with pytest.raises(RuntimeError, match="modified after being applied"):
            apply_migrations("postgresql://unused", migrations_dir=tmp_path)


def test_check_gold_integrity_validates_10_tables_nulls_uuid_and_prices():
    ok_state = _make_state(silver_rows=100, integrity_row=(100, 100, 0, 0, 0, 2, 90, 2, 0, 0, 0))
    with patch("gold.build_tables.psycopg.connect", side_effect=lambda dsn: _FakeConnection(ok_state)):
        res = check_gold_integrity("postgresql://unused")
        child_res = check_gold_child_integrity("postgresql://unused")
    assert res["passed"] is True
    assert res["business_table_count"] == 10
    assert res["violations"] == []
    assert child_res["passed"] is True
    assert child_res["violations"] == []

    # Missing/extra tables + null uuid + row mismatch + bad prices
    bad_state = _make_state(
        silver_rows=100,
        gold_tables=list(GOLD_BUSINESS_TABLES[:9]) + ["unexpected_extra"],
        integrity_row=(95, 95, 1, 0, 1, 30, 90, 20, 3, 1, 4),
    )
    with patch("gold.build_tables.psycopg.connect", side_effect=lambda dsn: _FakeConnection(bad_state)):
        bad = check_gold_integrity("postgresql://unused")
    assert bad["passed"] is False
    joined = " | ".join(bad["violations"])
    assert "Missing Gold tables" in joined
    assert "Unexpected extra Gold base tables" in joined
    assert "medicine_uuid IS NULL" in joined
    assert "Row count mismatch" in joined
    assert "source_url null/empty rate" in joined
    assert "salt_composition null rate" in joined
    assert "mrp <= 0" in joined
    assert "price_per_unit <= 0" in joined
    assert "updated_at IS NULL" in joined


def test_gold_10_table_incremental_sync_and_completeness_gate():
    state = _make_state(silver_rows=5)

    with (
        patch("gold.migrate.psycopg.connect", side_effect=lambda dsn: _FakeConnection(state)),
        patch("gold.build_tables.psycopg.connect", side_effect=lambda dsn: _FakeConnection(state)),
    ):
        # Default run (confirm_silver_complete=False) never deletes parent Gold medicines
        res1 = sync_all_gold_tables("postgresql://unused")
        res2 = sync_all_gold_tables("postgresql://unused")

        # Unsafe deletion gate refuses to delete when silver_count < min_silver_rows
        with pytest.raises(RuntimeError, match="Refusing destructive Gold deletion"):
            sync_gold_medicines(
                "postgresql://unused",
                confirm_silver_complete=True,
                min_silver_rows=1000,
            )

        # Explicitly confirmed full Silver snapshot enables orphan cleanup
        state["pending_deletes"] = 2
        res_prune = sync_gold_medicines(
            "postgresql://unused",
            confirm_silver_complete=True,
            min_silver_rows=5,
        )

    assert res1["medicines"]["inserted"] == 5
    assert res2["medicines"]["inserted"] == 0 and res2["medicines"]["unchanged"] == 5
    assert res1["medicines"]["migrations_applied"] == [
        "0001_initial_gold_schema",
        "0002_add_gold_uuid",
        "0003_normalized_10_gold_tables",
        "0004_add_image_storage_url",
    ]
    assert res2["medicines"]["migrations_applied"] == []
    assert set(res1["children"]["tables"].keys()) == set(GOLD_BUSINESS_TABLES[1:])
    assert res_prune["deleted"] == 2

    all_sql = "\n".join(state["queries"])
    assert "custom_evolved_col" in all_sql
    assert "cas_number" in all_sql
    assert "extra_ref" in all_sql
    assert "_dlt_list_idx" in all_sql
    assert 'WHERE "gold".medicines.row_hash IS DISTINCT FROM EXCLUDED.row_hash' in all_sql
    assert 'WHERE "gold".medicine_ingredients.row_hash IS DISTINCT FROM EXCLUDED.row_hash' in all_sql
    assert 'WHERE "gold".medicine_parties.row_hash IS DISTINCT FROM EXCLUDED.row_hash' in all_sql


def test_cursor_roundtrip():
    token = encode_cursor("Dolo 650 Tablet", "1mg_drug_74467")
    assert decode_cursor(token) == ("Dolo 650 Tablet", "1mg_drug_74467")


def _live_pg_dsn() -> str | None:
    return os.getenv("TEST_DATABASE_URL") or os.getenv("DATABASE_URL")


@pytest.fixture
def dlt_silver_sample20(tmp_path):
    """Load 20 real records from output/1mg_data.json through run_dlt_silver into a temp Postgres schema."""
    dsn = _live_pg_dsn()
    if not dsn:
        pytest.skip("Set TEST_DATABASE_URL or DATABASE_URL for live Postgres tests")

    silver_schema = "test_silver_gold10"
    gold_schema = "test_gold10"
    sample_path = Path("output/1mg_data.json")
    src_records = json.loads(sample_path.read_text(encoding="utf-8"))[:20]
    tmp_json = tmp_path / "sample20.json"
    tmp_json.write_text(json.dumps(src_records), encoding="utf-8")

    with psycopg.connect(dsn) as conn:
        conn.execute(f"DROP SCHEMA IF EXISTS {gold_schema} CASCADE; DROP SCHEMA IF EXISTS {silver_schema} CASCADE;")
        conn.commit()

    run_dlt_silver(
        input_path=tmp_json,
        errors_path=tmp_path / "errs.jsonl",
        dataset_name=silver_schema,
        pg_dsn=dsn,
        pipelines_dir=str(tmp_path / "dlt"),
    )
    try:
        yield dsn, silver_schema, gold_schema, src_records, tmp_path
    finally:
        with psycopg.connect(dsn) as conn:
            conn.execute(f"DROP SCHEMA IF EXISTS {gold_schema} CASCADE; DROP SCHEMA IF EXISTS {silver_schema} CASCADE;")
            conn.commit()


def test_gold_10_tables_live_postgres(dlt_silver_sample20):
    dsn, silver_schema, gold_schema, src_records, tmp_path = dlt_silver_sample20
    role_name = "test_pharma_api_ro"
    sample_id = src_records[0]["medicine_id"]
    first_word = src_records[0]["medicineName"].split()[0]
    expected_uses = sum(len(r.get("use_of") or []) for r in src_records)
    expected_ings = sum(len(r.get("ingredients") or []) for r in src_records)

    try:
        r1 = sync_all_gold_tables(dsn, silver_schema=silver_schema, gold_schema=gold_schema)
        ensure_api_readonly_role(dsn, role_name=role_name, gold_schema=gold_schema, silver_schema=silver_schema)
        chk = check_gold_integrity(dsn, silver_schema=silver_schema, gold_schema=gold_schema)
        assert chk["passed"] is True
        assert chk["business_table_count"] == 10
        assert chk["gold_count"] == len(src_records)
        assert r1["children"]["tables"]["medicine_uses"]["row_count"] == expected_uses
        assert r1["children"]["tables"]["medicine_ingredients"]["row_count"] == expected_ings
        assert r1["children"]["tables"]["medicine_parties"]["row_count"] > 0

        # Verify all 10 Gold tables use UUID primary keys and child FKs reference gold.medicines(medicine_uuid)
        with psycopg.connect(dsn) as conn:
            with conn.cursor() as cur:
                pks = dict(
                    cur.execute(
                        """
                        SELECT cl.relname, array_agg(a.attname || ':' || t.typname ORDER BY k.ord)
                        FROM pg_constraint c
                        JOIN pg_class cl ON cl.oid = c.conrelid
                        JOIN pg_namespace n ON n.oid = cl.relnamespace
                        CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY AS k(attnum, ord)
                        JOIN pg_attribute a ON a.attrelid = cl.oid AND a.attnum = k.attnum
                        JOIN pg_type t ON t.oid = a.atttypid
                        WHERE n.nspname = %s AND c.contype = 'p'
                        GROUP BY cl.relname
                        """,
                        (gold_schema,),
                    ).fetchall()
                )
                assert pks["medicines"] == ["medicine_uuid:uuid"]
                for child_tbl in GOLD_BUSINESS_TABLES[1:]:
                    assert len(pks[child_tbl]) == 1 and pks[child_tbl][0].endswith(":uuid"), pks[child_tbl]

                fks = dict(
                    cur.execute(
                        """
                        SELECT cl.relname, array_agg(a.attname || '->' || fcl.relname || '.' || fa.attname)
                        FROM pg_constraint c
                        JOIN pg_class cl ON cl.oid = c.conrelid
                        JOIN pg_namespace n ON n.oid = cl.relnamespace
                        JOIN pg_class fcl ON fcl.oid = c.confrelid
                        JOIN pg_attribute a ON a.attrelid = cl.oid AND a.attnum = c.conkey[1]
                        JOIN pg_attribute fa ON fa.attrelid = fcl.oid AND fa.attnum = c.confkey[1]
                        WHERE n.nspname = %s AND c.contype = 'f'
                        GROUP BY cl.relname
                        """,
                        (gold_schema,),
                    ).fetchall()
                )
                for child_tbl in GOLD_BUSINESS_TABLES[1:]:
                    assert fks[child_tbl] == ["medicine_uuid->medicines.medicine_uuid"], (child_tbl, fks)
                    null_med_ids = cur.execute(
                        f"SELECT COUNT(*) FROM {gold_schema}.{child_tbl} WHERE medicine_id IS NULL OR medicine_id = ''"
                    ).fetchone()[0]
                    assert null_med_ids == 0, f"{child_tbl} missing human-readable medicine_id"

        detail = get_medicine_by_id(dsn, sample_id, gold_schema=gold_schema)
        assert detail is not None
        assert detail["medicine_id"] == sample_id
        assert len(detail["use_of"]) == len(src_records[0].get("use_of") or [])
        by_uuid = get_medicine_by_uuid(dsn, str(detail["medicine_uuid"]), gold_schema=gold_schema)
        assert by_uuid is not None and by_uuid["medicine_id"] == sample_id

        # Shrink child list on a record via real dlt rerun -> reconciles and removes stale row cleanly
        target_rec = next(r for r in src_records if len(r.get("use_of") or []) >= 2)
        updated_rec = dict(target_rec)
        updated_rec["use_of"] = list(target_rec["use_of"])[:-1]
        upd_json = tmp_path / "sample20_shrunk.json"
        upd_json.write_text(
            json.dumps([updated_rec if r["medicine_id"] == target_rec["medicine_id"] else r for r in src_records]),
            encoding="utf-8",
        )
        run_dlt_silver(
            input_path=upd_json,
            errors_path=tmp_path / "errs_shrunk.jsonl",
            dataset_name=silver_schema,
            pg_dsn=dsn,
            pipelines_dir=str(tmp_path / "dlt"),
        )
        r2 = sync_all_gold_tables(dsn, silver_schema=silver_schema, gold_schema=gold_schema)
        assert r2["children"]["tables"]["medicine_uses"]["row_count"] == expected_uses - 1
        assert r2["children"]["tables"]["medicine_uses"]["deleted"] == 1

        fuzzy = search_medicines(dsn, query=first_word, gold_schema=gold_schema)
        assert len(fuzzy["items"]) >= 1
    finally:
        with psycopg.connect(dsn) as conn:
            with conn.cursor() as cur:
                cur.execute(f"DROP SCHEMA IF EXISTS {gold_schema} CASCADE")
                cur.execute(f"DROP SCHEMA IF EXISTS {silver_schema} CASCADE")
                cur.execute(f"REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM {role_name}")
                cur.execute(f"DROP ROLE IF EXISTS {role_name}")
            conn.commit()


@pytest.mark.skipif(not _live_pg_dsn(), reason="Set TEST_DATABASE_URL or DATABASE_URL for live Postgres tests")
def test_gold_list_order_matches_dlt_silver_source_order(tmp_path):
    dsn = _live_pg_dsn()
    assert dsn is not None
    silver_schema = "test_silver_order"
    gold_schema = "test_gold_order"

    sample_path = Path("output/1mg_data.json")
    src_records = json.loads(sample_path.read_text(encoding="utf-8"))[:20]
    tmp_json = tmp_path / "sample20.json"
    tmp_json.write_text(json.dumps(src_records), encoding="utf-8")

    with psycopg.connect(dsn) as conn:
        conn.execute(f"DROP SCHEMA IF EXISTS {gold_schema} CASCADE; DROP SCHEMA IF EXISTS {silver_schema} CASCADE;")
        conn.commit()

    try:
        run_dlt_silver(
            input_path=tmp_json,
            errors_path=tmp_path / "errs.jsonl",
            dataset_name=silver_schema,
            pg_dsn=dsn,
            pipelines_dir=str(tmp_path / "dlt"),
        )
        sync_all_gold_tables(dsn, silver_schema=silver_schema, gold_schema=gold_schema)

        with psycopg.connect(dsn) as conn:
            with conn.cursor() as cur:
                for rec in src_records:
                    mid = rec["medicine_id"]

                    expected_ings = [i["ingredient_name"] for i in (rec.get("ingredients") or [])]
                    got_ings = [
                        r[0]
                        for r in cur.execute(
                            f"SELECT i.ingredient_name FROM {gold_schema}.medicine_ingredients i "
                            f"JOIN {gold_schema}.medicines m ON m.medicine_uuid = i.medicine_uuid "
                            f"WHERE m.medicine_id=%s ORDER BY i.ingredient_order",
                            (mid,),
                        ).fetchall()
                    ]
                    assert got_ings == expected_ings

                    for raw_k, gold_tbl, ord_col, txt_col in (
                        ("use_of", "medicine_uses", "use_order", "use_text"),
                        ("warnings_and_precautions", "medicine_warnings", "warning_order", "warning_text"),
                        ("common_side_effect", "medicine_side_effects", "side_effect_order", "side_effect_text"),
                    ):
                        exp = rec.get(raw_k) or []
                        if isinstance(exp, str):
                            exp = [exp]
                        got = [
                            r[0]
                            for r in cur.execute(
                                f"SELECT c.{txt_col} FROM {gold_schema}.{gold_tbl} c "
                                f"JOIN {gold_schema}.medicines m ON m.medicine_uuid = c.medicine_uuid "
                                f"WHERE m.medicine_id=%s ORDER BY c.{ord_col}",
                                (mid,),
                            ).fetchall()
                        ]
                        assert got == exp

                    expected_ddi = [d["drug"] for d in (rec.get("drug_drug_interactions") or [])]
                    got_ddi = [
                        r[0]
                        for r in cur.execute(
                            f"SELECT d.drug FROM {gold_schema}.medicine_drug_interactions d "
                            f"JOIN {gold_schema}.medicines m ON m.medicine_uuid = d.medicine_uuid "
                            f"WHERE m.medicine_id=%s ORDER BY d.interaction_order",
                            (mid,),
                        ).fetchall()
                    ]
                    assert got_ddi == expected_ddi

                    expected_fi = [f["factor"] for f in (rec.get("food_interactions") or [])]
                    got_fi = [
                        r[0]
                        for r in cur.execute(
                            f"SELECT f.factor FROM {gold_schema}.medicine_food_interactions f "
                            f"JOIN {gold_schema}.medicines m ON m.medicine_uuid = f.medicine_uuid "
                            f"WHERE m.medicine_id=%s ORDER BY f.interaction_order",
                            (mid,),
                        ).fetchall()
                    ]
                    assert got_fi == expected_fi
    finally:
        with psycopg.connect(dsn) as conn:
            conn.execute(f"DROP SCHEMA IF EXISTS {gold_schema} CASCADE; DROP SCHEMA IF EXISTS {silver_schema} CASCADE;")
            conn.commit()


@pytest.mark.skipif(not _live_pg_dsn(), reason="Set TEST_DATABASE_URL or DATABASE_URL for live Postgres tests")
def test_gold_safety_interactions_single_row_per_topic_preserves_richer_info(tmp_path):
    dsn = _live_pg_dsn()
    assert dsn is not None
    silver_schema = "test_silver_safety_dedup"
    gold_schema = "test_gold_safety_dedup"

    sample_path = Path("output/1mg_data.json")
    real_recs = json.loads(sample_path.read_text(encoding="utf-8"))[:2]
    diff_rec = dict(real_recs[0])
    diff_rec["medicine_id"] = "1mg_diff_safety"
    diff_rec["source_url"] = "https://www.1mg.com/drugs/diff-safety-999991"
    diff_rec["safety_advise"] = {
        **diff_rec["safety_advise"],
        "Breast feeding": {"status": "CAUTION", "description": "Short breast feeding note"},
    }
    diff_rec["lactationInteraction"] = "Different lactation description"

    only_lac_rec = {
        "medicine_id": "1mg_only_lac",
        "medicineName": "Only Lac Tab",
        "medicine_type": "rx",
        "source_url": "https://www.1mg.com/drugs/only-lac-999992",
        "lactationInteraction": "Consult physician while nursing",
        "extracted_at": real_recs[0]["extracted_at"],
    }

    tmp_json = tmp_path / "safety_sample.json"
    tmp_json.write_text(json.dumps(real_recs + [diff_rec, only_lac_rec]), encoding="utf-8")

    with psycopg.connect(dsn) as conn:
        conn.execute(f"DROP SCHEMA IF EXISTS {gold_schema} CASCADE; DROP SCHEMA IF EXISTS {silver_schema} CASCADE;")
        conn.commit()

    try:
        run_dlt_silver(
            input_path=tmp_json,
            errors_path=tmp_path / "errs.jsonl",
            dataset_name=silver_schema,
            pg_dsn=dsn,
            pipelines_dir=str(tmp_path / "dlt"),
        )
        sync_all_gold_tables(dsn, silver_schema=silver_schema, gold_schema=gold_schema)

        with psycopg.connect(dsn) as conn:
            with conn.cursor() as cur:
                for r in real_recs:
                    rows = cur.execute(
                        f"SELECT s.interaction_type, s.status, s.description, s.additional_data "
                        f"FROM {gold_schema}.medicine_safety_interactions s "
                        f"JOIN {gold_schema}.medicines m ON m.medicine_uuid = s.medicine_uuid "
                        f"WHERE m.medicine_id=%s",
                        (r["medicine_id"],),
                    ).fetchall()
                    by_topic = {row[0]: row for row in rows}
                    assert set(by_topic.keys()) == {"alcohol", "pregnancy", "lactation", "driving", "kidney", "liver"}
                    assert len(rows) == 6
                    lac_row = by_topic["lactation"]
                    assert lac_row[1] == r["safety_advise"]["Breast feeding"]["status"]
                    assert lac_row[2] == r["safety_advise"]["Breast feeding"]["description"]

                diff_rows = cur.execute(
                    f"SELECT s.interaction_type, s.status, s.description, s.additional_data "
                    f"FROM {gold_schema}.medicine_safety_interactions s "
                    f"JOIN {gold_schema}.medicines m ON m.medicine_uuid = s.medicine_uuid "
                    f"WHERE m.medicine_id=%s AND s.interaction_type='lactation'",
                    ("1mg_diff_safety",),
                ).fetchall()
                assert len(diff_rows) == 1
                _, d_status, d_desc, d_extra = diff_rows[0]
                assert d_status == "CAUTION"
                blob = json.dumps({"status": d_status, "description": d_desc, "additional_data": d_extra})
                assert "CAUTION" in blob
                assert "Short breast feeding note" in blob
                assert "Different lactation description" in blob

                lac_only = cur.execute(
                    f"SELECT s.interaction_type, s.status, s.description "
                    f"FROM {gold_schema}.medicine_safety_interactions s "
                    f"JOIN {gold_schema}.medicines m ON m.medicine_uuid = s.medicine_uuid "
                    f"WHERE m.medicine_id=%s",
                    ("1mg_only_lac",),
                ).fetchall()
                assert lac_only == [("lactation", None, "Consult physician while nursing")]
    finally:
        with psycopg.connect(dsn) as conn:
            conn.execute(f"DROP SCHEMA IF EXISTS {gold_schema} CASCADE; DROP SCHEMA IF EXISTS {silver_schema} CASCADE;")
            conn.commit()


@pytest.mark.skipif(not _live_pg_dsn(), reason="Set TEST_DATABASE_URL or DATABASE_URL for live Postgres tests")
def test_check_gold_integrity_fails_on_old_bug_data_and_passes_clean(tmp_path):
    dsn = _live_pg_dsn()
    assert dsn is not None
    silver_schema = "test_silver_integrity_bugs"
    gold_schema = "test_gold_integrity_bugs"

    sample_path = Path("output/1mg_data.json")
    src_records = json.loads(sample_path.read_text(encoding="utf-8"))[:5]
    tmp_json = tmp_path / "sample5.json"
    tmp_json.write_text(json.dumps(src_records), encoding="utf-8")

    with psycopg.connect(dsn) as conn:
        conn.execute(f"DROP SCHEMA IF EXISTS {gold_schema} CASCADE; DROP SCHEMA IF EXISTS {silver_schema} CASCADE;")
        conn.commit()

    try:
        run_dlt_silver(
            input_path=tmp_json,
            errors_path=tmp_path / "errs.jsonl",
            dataset_name=silver_schema,
            pg_dsn=dsn,
            pipelines_dir=str(tmp_path / "dlt"),
        )
        # Before child sync, parent check_gold_integrity passes (unblocking gold_child_tables)
        sync_gold_medicines(dsn, silver_schema=silver_schema, gold_schema=gold_schema)
        assert check_gold_integrity(dsn, silver_schema=silver_schema, gold_schema=gold_schema)["passed"] is True

        sync_all_gold_tables(dsn, silver_schema=silver_schema, gold_schema=gold_schema)
        assert check_gold_integrity(dsn, silver_schema=silver_schema, gold_schema=gold_schema)["passed"] is True
        assert check_gold_child_integrity(dsn, silver_schema=silver_schema, gold_schema=gold_schema)["passed"] is True

        # Inject Bug 1 (scrambled order), missing child row, and Bug 4 (duplicate topic)
        with psycopg.connect(dsn) as conn:
            with conn.cursor() as cur:
                # Duplicate topic ('Kidney' alongside canonical 'kidney')
                cur.execute(
                    f"""
                    INSERT INTO {gold_schema}.medicine_safety_interactions (
                        interaction_id, medicine_uuid, medicine_id, interaction_type, status, description, additional_data, row_hash
                    )
                    SELECT
                        md5(interaction_id::text || '_dup')::uuid, medicine_uuid, medicine_id, 'Kidney', status, description, additional_data, row_hash
                    FROM {gold_schema}.medicine_safety_interactions
                    WHERE interaction_type = 'kidney'
                    LIMIT 1
                    """
                )
            conn.commit()

        dup_chk = check_gold_child_integrity(dsn, silver_schema=silver_schema, gold_schema=gold_schema)
        assert dup_chk["passed"] is False, f"Expected failure on duplicate safety topic, got: {dup_chk}"

        # Clean resync, then inject scrambled order in medicine_warnings (swap warning_order 0 and 1)
        sync_all_gold_tables(dsn, silver_schema=silver_schema, gold_schema=gold_schema)
        with psycopg.connect(dsn) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    WITH target_med AS (
                        SELECT medicine_uuid FROM {gold_schema}.medicine_warnings GROUP BY medicine_uuid HAVING COUNT(*) >= 2 LIMIT 1
                    ),
                    top2 AS (
                        SELECT w.warning_id, w.warning_text, w.warning_order
                        FROM {gold_schema}.medicine_warnings w
                        JOIN target_med t ON t.medicine_uuid = w.medicine_uuid
                        ORDER BY w.warning_order
                        LIMIT 2
                    ),
                    swapped AS (
                        SELECT
                            warning_id,
                            FIRST_VALUE(warning_text) OVER (ORDER BY warning_order DESC) AS new_text
                        FROM top2
                    )
                    UPDATE {gold_schema}.medicine_warnings w
                    SET warning_text = s.new_text
                    FROM swapped s
                    WHERE w.warning_id = s.warning_id
                    """
                )
            conn.commit()
        order_chk = check_gold_child_integrity(dsn, silver_schema=silver_schema, gold_schema=gold_schema)
        assert order_chk["passed"] is False, f"Expected failure on scrambled child order, got: {order_chk}"

        # Clean resync, then delete one child row -> count mismatch
        sync_all_gold_tables(dsn, silver_schema=silver_schema, gold_schema=gold_schema)
        with psycopg.connect(dsn) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"DELETE FROM {gold_schema}.medicine_uses WHERE use_id = (SELECT use_id FROM {gold_schema}.medicine_uses LIMIT 1)"
                )
            conn.commit()
        count_chk = check_gold_child_integrity(dsn, silver_schema=silver_schema, gold_schema=gold_schema)
        assert count_chk["passed"] is False, f"Expected failure on child count mismatch, got: {count_chk}"
    finally:
        with psycopg.connect(dsn) as conn:
            conn.execute(f"DROP SCHEMA IF EXISTS {gold_schema} CASCADE; DROP SCHEMA IF EXISTS {silver_schema} CASCADE;")
            conn.commit()


@pytest.mark.skipif(not _live_pg_dsn(), reason="Set TEST_DATABASE_URL or DATABASE_URL for live Postgres tests")
def test_image_storage_url_end_to_end_moto_and_non_verifying_preservation(monkeypatch, tmp_path):
    import boto3
    from moto import mock_aws

    dsn = _live_pg_dsn()
    assert dsn is not None
    silver_schema = "test_silver_img_url"
    gold_schema = "test_gold_img_url"

    monkeypatch.setenv("R2_ACCOUNT_ID", "")
    monkeypatch.setenv("R2_ENDPOINT_URL", "")
    monkeypatch.setenv("S3_ENDPOINT_URL", "")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("R2_PUBLIC_BASE_URL", "https://cdn.example.com/bucket/")

    recs = [
        {
            "medicine_id": "1mg_img_1",
            "medicineName": "Uploaded Image Med",
            "medicine_type": "rx",
            "salt_composition": "Paracetamol (650mg)",
            "product_image_url": "https://onemg.gumlet.io/uploaded.jpg",
            "source_url": "https://www.1mg.com/drugs/uploaded-1",
            "mrp": 10.0,
        },
        {
            "medicine_id": "1mg_img_2",
            "medicineName": "Missing Image Med",
            "medicine_type": "rx",
            "salt_composition": "Paracetamol (500mg)",
            "product_image_url": "https://onemg.gumlet.io/missing.jpg",
            "source_url": "https://www.1mg.com/drugs/missing-2",
            "mrp": 20.0,
        },
    ]
    in_json = tmp_path / "img_recs.json"
    in_json.write_text(json.dumps(recs), encoding="utf-8")

    with psycopg.connect(dsn) as conn:
        conn.execute(f"DROP SCHEMA IF EXISTS {gold_schema} CASCADE; DROP SCHEMA IF EXISTS {silver_schema} CASCADE;")
        conn.commit()

    try:
        with mock_aws():
            s3 = boto3.client("s3", region_name="us-east-1")
            s3.create_bucket(Bucket="pharma-img-test")
            s3.put_object(Bucket="pharma-img-test", Key="tata-1mg/images/1mg_img_1.jpg", Body=b"img-bytes")

            run_dlt_silver(
                s3_bucket="pharma-img-test",
                s3_image_prefix="tata-1mg/images",
                input_path=in_json,
                errors_path=tmp_path / "errs1.jsonl",
                dataset_name=silver_schema,
                pg_dsn=dsn,
                pipelines_dir=str(tmp_path / "dlt"),
                public_base_url="https://cdn.example.com/bucket/",
            )

        sync_all_gold_tables(dsn, silver_schema=silver_schema, gold_schema=gold_schema)

        expected_url = "https://cdn.example.com/bucket/tata-1mg/images/1mg_img_1.jpg"
        with psycopg.connect(dsn) as conn:
            silver_rows = dict(
                conn.execute(
                    f"SELECT medicine_id, (image_s3_key, image_storage_url) FROM {silver_schema}.medicines"
                ).fetchall()
            )
            gold_rows = dict(
                conn.execute(
                    f"SELECT m.medicine_id, (mi.image_url, mi.image_s3_key, mi.image_storage_url) "
                    f"FROM {gold_schema}.medicine_images mi "
                    f"JOIN {gold_schema}.medicines m ON m.medicine_uuid = mi.medicine_uuid"
                ).fetchall()
            )
        assert silver_rows["1mg_img_1"] == ("tata-1mg/images/1mg_img_1.jpg", expected_url)
        assert silver_rows["1mg_img_2"] == (None, None)
        assert gold_rows["1mg_img_1"] == (
            "https://onemg.gumlet.io/uploaded.jpg",
            "tata-1mg/images/1mg_img_1.jpg",
            expected_url,
        )
        assert gold_rows["1mg_img_2"] == ("https://onemg.gumlet.io/missing.jpg", None, None)

        d1 = get_medicine_by_id(dsn, "1mg_img_1", gold_schema=gold_schema)
        assert d1 is not None and d1["image_storage_url"] == expected_url
        d2 = get_medicine_by_id(dsn, "1mg_img_2", gold_schema=gold_schema)
        assert d2 is not None and d2["image_storage_url"] is None

        # Non-verifying rerun (no s3_bucket/s3_image_prefix) with updated mrp MUST preserve existing image keys/URLs
        updated_recs = [dict(recs[0], mrp=12.5), recs[1]]
        upd_json = tmp_path / "img_recs_upd.json"
        upd_json.write_text(json.dumps(updated_recs), encoding="utf-8")

        run_dlt_silver(
            s3_bucket=None,
            s3_image_prefix=None,
            input_path=upd_json,
            errors_path=tmp_path / "errs2.jsonl",
            dataset_name=silver_schema,
            pg_dsn=dsn,
            pipelines_dir=str(tmp_path / "dlt"),
        )
        sync_all_gold_tables(dsn, silver_schema=silver_schema, gold_schema=gold_schema)

        with psycopg.connect(dsn) as conn:
            silver_after = conn.execute(
                f"SELECT mrp, image_s3_key, image_storage_url FROM {silver_schema}.medicines WHERE medicine_id='1mg_img_1'"
            ).fetchone()
            gold_after = conn.execute(
                f"SELECT mi.image_s3_key, mi.image_storage_url FROM {gold_schema}.medicine_images mi "
                f"JOIN {gold_schema}.medicines m ON m.medicine_uuid = mi.medicine_uuid WHERE m.medicine_id='1mg_img_1'"
            ).fetchone()
        assert float(silver_after[0]) == 12.5
        assert silver_after[1:] == ("tata-1mg/images/1mg_img_1.jpg", expected_url)
        assert gold_after == ("tata-1mg/images/1mg_img_1.jpg", expected_url)
    finally:
        with psycopg.connect(dsn) as conn:
            conn.execute(f"DROP SCHEMA IF EXISTS {gold_schema} CASCADE; DROP SCHEMA IF EXISTS {silver_schema} CASCADE;")
            conn.commit()


def test_gold_search_medicines_by_ingredient_cross_unit(tmp_path):
    from decimal import Decimal

    from gold.queries import search_medicines_by_ingredient

    dsn = _live_pg_dsn()
    if not dsn:
        pytest.skip("Set TEST_DATABASE_URL or DATABASE_URL for live Postgres tests")

    silver_schema = "test_silver_ing_q"
    gold_schema = "test_gold_ing_q"
    recs = [
        {
            "medicine_id": "1mg_ing_combo",
            "medicineName": "Aceclo Para Combo",
            "salt_composition": "Aceclofenac 10mg and Paracetamol 5mg",
            "mrp": 35.0,
        },
        {
            "medicine_id": "1mg_ing_2g",
            "medicineName": "Amox 2gm Powder",
            "salt_composition": "Amoxicillin 2 gm",
            "mrp": 95.0,
        },
        {
            "medicine_id": "1mg_ing_15g",
            "medicineName": "Amox 15g Pack",
            "salt_composition": "Amoxicillin 15 g",
            "mrp": 420.0,
        },
    ]
    in_json = tmp_path / "ing_q.json"
    in_json.write_text(json.dumps(recs), encoding="utf-8")

    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"DROP SCHEMA IF EXISTS {gold_schema} CASCADE; DROP SCHEMA IF EXISTS {silver_schema} CASCADE;")

    try:
        run_dlt_silver(
            input_path=in_json,
            errors_path=tmp_path / "errs.jsonl",
            dataset_name=silver_schema,
            pg_dsn=dsn,
            pipelines_dir=str(tmp_path / "dlt"),
        )
        sync_all_gold_tables(dsn, silver_schema=silver_schema, gold_schema=gold_schema, confirm_silver_complete=True)

        aceclo = search_medicines_by_ingredient(
            dsn, "Aceclofenac", strength=Decimal("10"), unit="mg", gold_schema=gold_schema
        )["items"]
        assert [r["medicine_id"] for r in aceclo] == ["1mg_ing_combo"]
        assert aceclo[0]["salt_composition"] == "Aceclofenac 10mg and Paracetamol 5mg"

        para = search_medicines_by_ingredient(
            dsn, "Paracetamol", strength=Decimal("5"), unit="mg", gold_schema=gold_schema
        )["items"]
        assert [r["medicine_id"] for r in para] == ["1mg_ing_combo"]

        amox_lt_10g = search_medicines_by_ingredient(
            dsn, "Amoxicillin", lt_strength=Decimal("10"), unit="g", gold_schema=gold_schema
        )["items"]
        assert [r["medicine_id"] for r in amox_lt_10g] == ["1mg_ing_2g"]
    finally:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f"DROP SCHEMA IF EXISTS {gold_schema} CASCADE; DROP SCHEMA IF EXISTS {silver_schema} CASCADE;")
