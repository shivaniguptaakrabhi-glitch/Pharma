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

    # Chemical prefix commas & descriptive 'and' phrases must NOT split into fake ingredients
    arteether = parse_salt_ingredients("Alpha, Beta-Arteether (150mg)")
    assert len(arteether) == 1
    assert arteether[0]["ingredient_name"] == "Alpha, Beta-Arteether"
    assert arteether[0]["ingredient_strength"] == "150"

    phrase = parse_salt_ingredients("Cough and Cold Relief")
    assert len(phrase) == 1
    assert phrase[0]["ingredient_name"] == "Cough and Cold Relief"

    # '&' combos and strength-qualified commas still split cleanly
    cal_d3 = parse_salt_ingredients("Calcium & Vitamin D3 (500mg)")
    assert [x["ingredient_name"] for x in cal_d3] == ["Calcium", "Vitamin D3"]
    amox_clav = parse_salt_ingredients("Amoxycillin (500mg), Clavulanic Acid (125mg)")
    assert [x["ingredient_name"] for x in amox_clav] == ["Amoxycillin", "Clavulanic Acid"]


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


def test_snomed_mapping_and_equivalent_medicine_linking():
    from silver.normalization import (
        are_equivalent_medicines,
        lookup_snomed_substance,
        normalize_medicine_name,
        strip_salt_suffixes,
    )

    class _FakeSnowstorm:
        def search_concepts(self, term, semantic_tag=None, limit=5):
            tl = term.lower()
            if tl == "acetaminophen":
                return {"items": [{"conceptId": "387517004", "pt": "Acetaminophen", "active": True}]}
            if tl == "paracetamol":
                return {"items": [{"conceptId": "387517004", "pt": "Acetaminophen", "active": True}]}
            if tl == "unrelated_test":
                return {"items": [{"conceptId": "99999999", "pt": "Something unrelated", "active": True}]}
            if tl == "sodium chloride":
                return {"items": [{"conceptId": "387390002", "fsn": "Sodium chloride (substance)", "active": True}]}
            return {"items": []}

    # Unrelated single result must NOT be accepted
    assert lookup_snomed_substance("unrelated_test", snowstorm_client=_FakeSnowstorm()) is None

    # Synonym whose PT/FSN differs is not auto-accepted; instead recorded for review
    review_queue: list[dict] = []
    assert (
        lookup_snomed_substance(
            "Paracetamol",
            snowstorm_client=_FakeSnowstorm(),
            review_candidates_out=review_queue,
        )
        is None
    )
    assert len(review_queue) == 1
    assert review_queue[0]["candidate_sctid"] == 387517004
    assert review_queue[0]["reason"] == "synonym_or_non_exact_match_needs_review"

    # Exact PT or FSN match succeeds
    sctid = lookup_snomed_substance("Acetaminophen", snowstorm_client=_FakeSnowstorm())
    assert sctid == 387517004
    assert lookup_snomed_substance("Sodium Chloride", snowstorm_client=_FakeSnowstorm()) == 387390002
    assert strip_salt_suffixes("Sodium Chloride") == "sodium chloride"
    assert normalize_medicine_name("Dolo 650mg Tablet") == "Dolo 650 mg Tablet"

    snomed_map = {"paracetamol": sctid, "diclofenac": 7034005}
    med_1mg = {
        "dosage_form": "Tablet",
        "ingredients": [
            {"ingredient_name": "Tramadol", "strength_mg": 37.5},
            {"ingredient_name": "Paracetamol", "strength_mg": 325},
        ],
    }
    med_abdm = {
        "dosage_form": "Oral tablet",
        "ingredients": [
            {"ingredient_name": "Acetaminophen", "snomed_sctid": 387517004, "strength_mg": 325},
            {"ingredient_name": "Tramadol", "strength_mg": 37.5},
        ],
    }
    ok, reason, conf = are_equivalent_medicines(med_1mg, med_abdm, snomed_by_name=snomed_map)
    assert ok is True
    assert reason == "snomed_composition_match"
    assert conf == 1.0

    # Salt stripping must not silently equate Diclofenac Sodium with Diclofenac
    diclo_sodium = {
        "dosage_form": "Tablet",
        "ingredients": [{"ingredient_name": "Diclofenac Sodium", "strength_mg": 50}],
    }
    diclo_base = {
        "dosage_form": "Tablet",
        "ingredients": [{"ingredient_name": "Diclofenac", "snomed_sctid": 7034005, "strength_mg": 50}],
    }
    ok_salt, _, _ = are_equivalent_medicines(diclo_sodium, diclo_base, snomed_by_name=snomed_map)
    assert ok_salt is False

    # Denominator must be included in equivalence check (125 mg/5 ml != 125 mg/1 ml)
    conc_5ml = {
        "dosage_form": "Oral syrup",
        "ingredients": [
            {
                "ingredient_name": "Acetaminophen",
                "snomed_sctid": 387517004,
                "strength_value": 125,
                "strength_unit": "mg",
                "denominator_value": 5,
                "denominator_unit": "ml",
            }
        ],
    }
    conc_1ml = {
        "dosage_form": "Oral syrup",
        "ingredients": [
            {
                "ingredient_name": "Acetaminophen",
                "snomed_sctid": 387517004,
                "strength_value": 125,
                "strength_unit": "mg",
                "denominator_value": 1,
                "denominator_unit": "ml",
            }
        ],
    }
    ok_conc, reason_conc, conf_conc = are_equivalent_medicines(conc_5ml, conc_1ml)
    assert ok_conc is False
    assert reason_conc == "mismatch"
    assert conf_conc == 0.0

    ok_same_conc, reason_same_conc, conf_same_conc = are_equivalent_medicines(conc_5ml, conc_5ml)
    assert ok_same_conc is True
    assert reason_same_conc == "snomed_composition_match"
    assert conf_same_conc == 1.0

    # Missing strength must return "not enough information", never a match
    no_strength_a = {
        "dosage_form": "Tablet",
        "ingredients": [{"ingredient_name": "Acetaminophen", "snomed_sctid": 387517004}],
    }
    no_strength_b = {
        "dosage_form": "Oral tablet",
        "ingredients": [{"ingredient_name": "Acetaminophen", "snomed_sctid": 387517004}],
    }
    ok_ns, reason_ns, conf_ns = are_equivalent_medicines(no_strength_a, no_strength_b)
    assert ok_ns is False
    assert reason_ns == "not enough information"
    assert conf_ns == 0.0


def test_snomed_entity_aliases_sql_matches_gold_v2_schema(monkeypatch):
    from unittest.mock import MagicMock

    from silver.normalization.snomed_mapping import (
        audit_snomed_substance_aliases,
        resolve_snomed_substance_aliases,
    )

    executed_sql: list[str] = []

    class _FakeCur:
        def __init__(self):
            self._last_sql = ""

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, sql_text, params=None):
            self._last_sql = sql_text
            executed_sql.append(sql_text)

        def executemany(self, sql_text, params=None):
            self._last_sql = sql_text
            executed_sql.append(sql_text)

        def fetchall(self):
            if "SELECT ea.alias_id" in self._last_sql:
                return [("alias-1", "paracetamol", 387517004, "acetaminophen")]
            return []

        def fetchone(self):
            return ("batch-abdm-uuid",)

    fake_conn = MagicMock()
    fake_conn.cursor.return_value = _FakeCur()

    flagged = audit_snomed_substance_aliases(fake_conn, purge=False)
    assert len(flagged) == 1
    assert "alias_kind IN ('synonym', 'preferred_term')" in executed_sql[-1]
    assert "alias_type" not in executed_sql[-1]

    class _FakeSnowstormClient:
        def __init__(self, cfg, cache):
            pass

        def search_concepts(self, term, limit=5):
            if term.lower() == "acetaminophen":
                return {"items": [{"concept_id": "387517004", "preferred_term": "Acetaminophen", "active": True}]}
            return {"items": []}

    import sys
    import types

    fake_cache_mod = types.ModuleType("pharma_core.cache")
    fake_cache_mod.RedisCacheManager = lambda *_args, **_kwargs: None
    fake_ctx_mod = types.ModuleType("pharma_core.context")
    fake_ctx_mod.load_core_config = lambda _env: types.SimpleNamespace(snowstorm_enabled=True)
    fake_ss_mod = types.ModuleType("pharma_core.snowstorm_client")
    fake_ss_mod.SnowstormClient = _FakeSnowstormClient
    monkeypatch.setitem(sys.modules, "pharma_core.cache", fake_cache_mod)
    monkeypatch.setitem(sys.modules, "pharma_core.context", fake_ctx_mod)
    monkeypatch.setitem(sys.modules, "pharma_core.snowstorm_client", fake_ss_mod)
    monkeypatch.setenv("SNOWSTORM_ENABLED", "true")

    resolved = resolve_snomed_substance_aliases(
        fake_conn,
        ["Acetaminophen"],
        {387517004: "ing-uuid-1"},
        source_abdm_id="src-abdm-uuid",
        batch_abdm_id="batch-abdm-uuid",
    )
    assert resolved == {"acetaminophen": 387517004}
    insert_sql = executed_sql[-1]
    assert "INSERT INTO gold.entity_aliases" in insert_sql
    assert "alias_kind" in insert_sql
    assert "batch_id" in insert_sql
    assert "entity_scope" not in insert_sql
    assert "alias_type" not in insert_sql
    assert "confidence_score" not in insert_sql
