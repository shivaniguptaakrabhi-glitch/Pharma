"""Scale benchmark (4-lakh matching throughput) and Gold v2 observability/replay tests."""

from __future__ import annotations

import time
from unittest.mock import MagicMock

from gold.builders.build_tables_v2 import (
    _base_substance,
    _extract_abdm_strengths,
    _form_family,
    _load_hospital_from_silver,
    _match_abdm_clinical_drug,
    _release_tag,
    compute_gold_v2_quality_metrics,
)


def test_compute_gold_v2_quality_metrics_and_alerts() -> None:
    cur = MagicMock()
    cur.fetchone.side_effect = [
        (500,),         # total_presentations
        (100, 500, 400),  # verified_1mg, total_1mg, unreviewed_total -> 0.20 (< 0.30)
        (0,),           # orphan_crosswalks
    ]
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cur

    report = compute_gold_v2_quality_metrics(conn)
    assert report["total_presentations"] == 500
    assert report["auto_link_rate"] == 0.2
    assert report["orphan_crosswalks"] == 0
    assert report["passed"] is True
    assert "low_auto_link_rate:0.2" in report["alerts"]


def test_four_lakh_scale_matching_throughput_benchmark() -> None:
    """Benchmark deterministic ABDM matching across 10,000 items (extrapolates cleanly to 400,000)."""
    abdm_cd_index = {
        ("paracetamol",): [("cd-uuid-1", 387517004, "Paracetamol 650 mg oral tablet", "tablet", "ir", [(650.0, "mg")])],
        ("baclofen",): [("cd-uuid-2", 330116003, "Baclofen 10 mg oral tablet", "tablet", "ir", [(10.0, "mg")])],
    }
    dedup_ings = [("ing-uuid", 1, "Paracetamol", "650 mg", 650.0, "mg", 650.0)]
    started = time.perf_counter()
    matched = 0
    for _ in range(10000):
        if _match_abdm_clinical_drug(abdm_cd_index, dedup_ings, "Tablet", "Dolo 650 Tablet") is not None:
            matched += 1
    elapsed = time.perf_counter() - started
    assert matched == 10000
    # 10k matches must finish well under 2.0s (<= ~80s for 4 lakh in pure Python)
    assert elapsed < 2.0
    assert _base_substance("Paracetamol IP") == "paracetamol"
    assert _form_family("Oral Tablet") == "tablet"
    assert _release_tag("Sustained Release") == "sr"
    assert _extract_abdm_strengths("Paracetamol 650 mg oral tablet") == [(650.0, "mg")]


def test_hospital_silver_reconciles_removed_items_and_aliases() -> None:
    """Verify _load_hospital_from_silver retires removed formulary codes and deletes removed aliases."""
    src_cur = MagicMock()
    dst_cur = MagicMock()
    # 1st fetchall: hospital_tenants; 2nd fetchall: hospital_formulary_items
    src_cur.fetchall.side_effect = [
        [("11111111-1111-1111-1111-111111111111", "hosp-a", "Hospital A")],
        [
            (
                "11111111-1111-1111-1111-111111111111",
                "hosp-a",
                "CODE_A",
                "Dolo 650",
                "Paracetamol",
                "active",
                True,
                None,
                None,
                30.0,
                22.0,
                100,
                '["Dolo 650"]',
                "rh1",
                "rowh1",
            )
        ],
    ]
    # _table_exists -> True
    check_cur = MagicMock()
    check_cur.fetchone.return_value = (True,)

    conn = MagicMock()
    conn.cursor.return_value.__enter__.side_effect = [check_cur, src_cur, dst_cur]

    loaded = _load_hospital_from_silver(conn, abdm_maps={"cd_by_sctid": {}})
    assert loaded == 1

    executed_sqls = [str(call.args[0]) for call in dst_cur.execute.call_args_list]
    assert any("DELETE FROM gold.hospital_aliases" in s and "NOT (alias_id = ANY" in s for s in executed_sqls)
    assert any("UPDATE gold.hospital_formulary" in s and "formulary_status = 'retired'" in s and "NOT (local_drug_code = ANY" in s for s in executed_sqls)
    assert any("UPDATE gold.hospital_pricing_stock" in s and "availability_status = 'out_of_stock'" in s for s in executed_sqls)
    assert any("DELETE FROM gold.hospital_aliases ha" in s and "NOT (hf.local_drug_code = ANY" in s for s in executed_sqls)
    conn.commit.assert_called_once()


def test_match_abdm_clinical_drug_rejects_ambiguous_and_unsafe_salt_fallback() -> None:
    """Ambiguous multi-candidate matches and salt-stripping / SCTID-disagreeing fallbacks must return None."""
    # 1. Ambiguous: 2 distinct ABDM clinical drugs pass all checks -> must return None
    ambig_index = {
        ("paracetamol",): [
            ("cd-1", 101, "Paracetamol 650 mg oral tablet", "tablet", "ir", [(650.0, "mg")]),
            ("cd-2", 102, "Paracetamol 650 mg chewable tablet", "tablet", "ir", [(650.0, "mg")]),
        ]
    }
    ings = [("ing-1", 1, "Paracetamol", "650 mg", 650.0, "mg", 650.0)]
    assert _match_abdm_clinical_drug(ambig_index, ings, "Tablet", "Dolo 650") is None

    # 2. Resolved sctid_key that misses abdm_cd_sctid_index must NOT fall back to base-name index
    sctid_index = {(999999,): [("cd-other", 999, "Paracetamol 650 mg oral tablet", "tablet", "ir", [(650.0, "mg")])]}
    single_index = {("paracetamol",): [("cd-1", 101, "Paracetamol 650 mg oral tablet", "tablet", "ir", [(650.0, "mg")])]}
    assert (
        _match_abdm_clinical_drug(
            single_index,
            ings,
            "Tablet",
            "Dolo 650",
            sctid_key=(123456,),
            abdm_cd_sctid_index=sctid_index,
        )
        is None
    )

    # 3. Salt-stripped name fallback must NOT match a different salt form
    salt_index = {("metoprolol",): [("cd-tart", 201, "Metoprolol Tartrate 50 mg oral tablet", "tablet", "ir", [(50.0, "mg")])]}
    succinate_ings = [("ing-2", 1, "Metoprolol Succinate", "50 mg", 50.0, "mg", 50.0)]
    assert _match_abdm_clinical_drug(salt_index, succinate_ings, "Tablet", "Metolar XR 50") is None


def test_match_abdm_clinical_drug_rejects_swapped_strengths_and_concentration_mismatch() -> None:
    """Swapped multi-ingredient strengths, concentration denominator differences, and missing strengths must be rejected."""
    abdm_sctid_idx = {
        (100, 200): [
            (
                "cd-combo",
                9001,
                "Paracetamol 500 mg and Caffeine 65 mg oral tablet",
                "tablet",
                "ir",
                [(65.0, "mg"), (500.0, "mg")],
                [("sctid:100", 500.0, "mg", None, None), ("sctid:200", 65.0, "mg", None, None)],
            )
        ]
    }
    # Same ingredients & same strengths -> match
    same_ings = [
        ("u1", 1, "Paracetamol", "500 mg", 500.0, "mg", 500.0),
        ("u2", 2, "Caffeine", "65 mg", 65.0, "mg", 65.0),
    ]
    assert _match_abdm_clinical_drug(
        {}, same_ings, "Tablet", "P+C", sctid_key=(100, 200), abdm_cd_sctid_index=abdm_sctid_idx, ing_sctids=[100, 200]
    ) == ("cd-combo", 9001)

    # Swapped strengths -> MUST reject
    swapped_ings = [
        ("u1", 1, "Paracetamol", "65 mg", 65.0, "mg", 65.0),
        ("u2", 2, "Caffeine", "500 mg", 500.0, "mg", 500.0),
    ]
    assert (
        _match_abdm_clinical_drug(
            {}, swapped_ings, "Tablet", "P+C", sctid_key=(100, 200), abdm_cd_sctid_index=abdm_sctid_idx, ing_sctids=[100, 200]
        )
        is None
    )

    # Different concentration denominator (125 mg/5 ml vs 125 mg/1 ml) -> MUST reject
    conc_idx = {
        (100,): [
            (
                "cd-syrup",
                9002,
                "Paracetamol 125 mg/5 ml oral syrup",
                "syrup",
                "ir",
                [(5.0, "ml"), (125.0, "mg")],
                [("sctid:100", 125.0, "mg", 5.0, "ml")],
            )
        ]
    }
    conc_1ml = [("u1", 1, "Paracetamol", "125 mg/ml", 125.0, "mg/ml", None)]
    assert (
        _match_abdm_clinical_drug(
            {}, conc_1ml, "Syrup", "Para Syrup", sctid_key=(100,), abdm_cd_sctid_index=conc_idx, ing_sctids=[100]
        )
        is None
    )

    # Missing strength on one side -> MUST reject
    missing_strength = [("u1", 1, "Paracetamol", None, None, None, None)]
    assert (
        _match_abdm_clinical_drug(
            {}, missing_strength, "Syrup", "Para Syrup", sctid_key=(100,), abdm_cd_sctid_index=conc_idx, ing_sctids=[100]
        )
        is None
    )


def test_abdm_reconciliation_blocks_incomplete_tables_and_unresolved_fks(monkeypatch) -> None:
    """Missing Silver tables or unresolved substance/route SCTIDs must block before deleting Gold associations."""
    import pytest
    import gold.builders.v2_abdm_loader as abdm_loader

    # Case 1: Missing abdm_substances or abdm_clinical_drug_ingredients blocks immediately
    monkeypatch.setattr(
        abdm_loader,
        "_table_exists",
        lambda _conn, _schema, tbl: tbl == "abdm_clinical_drugs",
    )
    with pytest.raises(RuntimeError, match="Incomplete ABDM Silver snapshot"):
        abdm_loader._load_abdm_from_silver(MagicMock())

    # Case 2: Unresolved substance SCTID in abdm_clinical_drug_ingredients aborts BEFORE DELETE
    class _FakeCur:
        def __init__(self, state):
            self.state = state
            self._last = ""

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, sql_obj, params=None):
            s = str(sql_obj)
            self._last = s
            self.state["executed"].append(s)

        def executemany(self, sql_obj, rows):
            self.state["executed"].append(str(sql_obj))

        def fetchall(self):
            if "abdm_substances" in self._last:
                return [(387517004, "Acetaminophen", "acetaminophen", None, None, None, None, None, None, None, None, None)]
            if "abdm_clinical_drug_ingredients" in self._last:
                # 999999999 is missing from abdm_substances!
                return [(322236009, 999999999, 1, "Missing Substance", "500 mg", 500, "mg", 500, None, None)]
            if "abdm_clinical_drugs" in self._last:
                return [(322236009, "Acetaminophen 500 mg oral tablet", None, None, 1, None, None, None, None, None)]
            return []

    state = {"executed": []}
    conn = MagicMock()
    conn.cursor.side_effect = lambda: _FakeCur(state)
    monkeypatch.setattr(
        abdm_loader,
        "_table_exists",
        lambda _conn, _schema, tbl: tbl in {"abdm_clinical_drugs", "abdm_substances", "abdm_clinical_drug_ingredients"},
    )
    with pytest.raises(RuntimeError, match="unresolved substance SCTID"):
        abdm_loader._load_abdm_from_silver(conn)
    assert not any("DELETE FROM gold.clinical_drug_ingredients" in s for s in state["executed"])


def test_api_login_role_migration_and_env_example() -> None:
    """Verify migration 0014 wires pharma_api_ro -> app_reader and .env.example avoids NOLOGIN app_reader."""
    from pathlib import Path

    root = Path(__file__).resolve().parents[3]
    mig = (root / "pharma-dagster-pipeline/gold/migrations/v2/0014_v2_api_login_role.sql").read_text(encoding="utf-8")
    assert "CREATE ROLE pharma_api_ro" in mig
    assert "NOBYPASSRLS" in mig
    assert "GRANT app_reader TO pharma_api_ro" in mig
    assert "fn_search_candidate_presentations" in mig

    env_ex = (root / "pharma-rest-api-py/.env.example").read_text(encoding="utf-8")
    assert "postgresql://pharma_api_ro:" in env_ex
    assert "postgresql://app_reader:" not in env_ex


def test_ranked_candidate_search_migration_and_run_specific_batches() -> None:
    """Verify 0015 ranks candidates before LIMIT 500 and _make_run_batch_id produces run-specific IDs."""
    from pathlib import Path
    from gold.builders.v2_common import _make_run_batch_id

    root = Path(__file__).resolve().parents[3]
    sql_15 = (root / "pharma-dagster-pipeline/gold/migrations/v2/0015_v2_ranked_candidate_search.sql").read_text(encoding="utf-8")
    assert "idx_hospital_formulary_local_name_trgm" in sql_15
    assert "ORDER BY best_prio ASC, best_sim DESC, presentation_id ASC" in sql_15
    assert "Supersedes gold.fn_search_candidate_presentations" in sql_15
    assert "SET search_path = pg_catalog" in sql_15
    assert "SET search_path = pg_catalog, public" not in sql_15
    assert "OPERATOR(%1$I.%%)" in sql_15
    assert "JOIN gold.presentations p ON p.presentation_id = hf.presentation_id" in sql_15

    # Omitted run_id generates distinct batch IDs per run; explicit run_id is replay-deterministic
    b1, r1 = _make_run_batch_id("abdm")
    b2, r2 = _make_run_batch_id("abdm")
    assert r1 != r2 and b1 != b2
    b_rep1, _ = _make_run_batch_id("abdm", run_id="dagster-run-42")
    b_rep2, _ = _make_run_batch_id("abdm", run_id="dagster-run-42")
    assert b_rep1 == b_rep2
