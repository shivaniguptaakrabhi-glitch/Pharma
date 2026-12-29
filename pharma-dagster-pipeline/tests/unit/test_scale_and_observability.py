"""Scale benchmark (4-lakh matching throughput) and Gold v2 observability/replay tests."""

from __future__ import annotations

import time
from unittest.mock import MagicMock

from gold.builders.build_tables_v2 import (
    _base_substance,
    _extract_abdm_strengths,
    _form_family,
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
