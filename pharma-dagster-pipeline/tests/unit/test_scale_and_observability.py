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
