"""Unit tests for relationship nomenclature mapping and multi-drug regimen safety scoring."""

from __future__ import annotations

from pharma_core.abdm_client import AbdmHybridClient
from pharma_core.cache import RedisCacheManager
from pharma_core.clinical_rules import ClinicalRulesEngine
from pharma_core.context import load_core_config
from pharma_core.relationship_engine import RelationshipIntelligenceEngine
from tests.fakes import FakeRedis, TENANT_A, USER_A


class _FakeNomRepo:
    def get_nomenclature_mapping(self, **_kwargs):
        return {
            "presentation_id": "p-1",
            "clinical_drug": {
                "clinical_drug_id": "cd-1",
                "abdm_generic_sctid": None,
                "canonical_name": "Paracetamol 650 mg Tablet",
                "dosage_form": "Tablet",
                "ing_strengths_mg": [650],
            },
            "crosswalks": [],
            "abdm_nomenclature_candidates": [
                {
                    "clinical_drug_id": "cd-abdm-2",
                    "abdm_generic_sctid": "372665008000000002",
                    "canonical_name": "Paracetamol 500 mg Capsule",
                    "dosage_form": "Capsule",
                    "ing_strengths_mg": [500],
                },
                {
                    "clinical_drug_id": "cd-abdm-1",
                    "abdm_generic_sctid": "372665008000000001",
                    "canonical_name": "Paracetamol 650 mg Tablet",
                    "dosage_form": "Tablet",
                    "ing_strengths_mg": [650],
                },
            ],
        }


def test_nomenclature_ranks_exact_form_and_name_first() -> None:
    cfg = load_core_config({})
    cache = RedisCacheManager(FakeRedis())
    rel = RelationshipIntelligenceEngine(_FakeNomRepo(), AbdmHybridClient(cfg, cache))  # type: ignore[arg-type]
    out = rel.map_nomenclature(
        tenant_id=TENANT_A,
        user_subject=USER_A,
        snapshot={"show_unverified_crosswalks": False},
        identifier="p-1",
    )
    assert out["mapping_status"] == "local_candidate_matched"
    top = out["suggested_abdm_mappings"][0]
    assert top["abdm_generic_sctid"] == "372665008000000001"
    assert top["computed_confidence"] >= 0.9


class _FakeRegimenRepo:
    def fetch_regimen_clinical_data(self, **_kwargs):
        return {
            "resolved_drugs": [
                {"presentation_id": "p1", "clinical_drug_id": "cd1", "canonical_name": "Drug A"},
                {"presentation_id": "p2", "clinical_drug_id": "cd2", "canonical_name": "Drug B"},
            ],
            "drug_ingredients": [
                {"clinical_drug_id": "cd1", "ingredient_id": "i1", "ingredient_name": "Paracetamol", "strength_raw": "500 mg", "strength_mg": "500"},
                {"clinical_drug_id": "cd2", "ingredient_id": "i2", "ingredient_name": "Warfarin", "strength_raw": "5 mg", "strength_mg": "5"},
            ],
            "direct_ingredients": [],
            "ingredient_interactions": [
                {"ingredient_a_id": "i1", "ingredient_b_id": "i2", "severity": "major", "effect": "INR rise", "advice": "Monitor INR"}
            ],
            "safety_advice": [
                {"clinical_drug_id": "cd2", "interaction_type": "pregnancy", "status": "CONTRAINDICATED", "description": "Teratogenic", "source_code": "abdm"}
            ],
            "food_interactions": [],
            "drug_interactions": [
                {"clinical_drug_id": "cd1", "interacting_drug_name": "Warfarin", "severity": "major", "effect": "Bleeding risk", "advice": "Monitor INR", "source_code": "abdm"}
            ],
        }


def test_regimen_safety_flags_contraindicated_risk_and_cross_ddi() -> None:
    rules = ClinicalRulesEngine(_FakeRegimenRepo())  # type: ignore[arg-type]
    res = rules.check_regimen_safety(
        tenant_id=TENANT_A,
        user_subject=USER_A,
        presentation_ids=["p1", "p2"],
        clinical_drug_ids=[],
        ingredient_ids=[],
        patient_flags=["pregnancy"],
    )
    assert res["overall_risk_level"] == "contraindicated"
    assert res["duplicate_ingredients"] == []
    assert len(res["ingredient_interactions"]) == 1
    assert len(res["matched_regimen_drug_interactions"]) == 1
    assert res["matched_regimen_drug_interactions"][0]["interacting_drug_name"] == "Warfarin"
    assert res["safety_alerts"][0]["status"] == "CONTRAINDICATED"


class _FakeDirectAndUnitRepo:
    def fetch_regimen_clinical_data(self, **_kwargs):
        return {
            "resolved_drugs": [
                {"presentation_id": "p1", "presentation_name": "VitD 60K", "clinical_drug_id": "cd1", "canonical_name": "Cholecalciferol 60000 IU"},
                {"presentation_id": "p2", "presentation_name": "VitD Plus", "clinical_drug_id": "cd2", "canonical_name": "Cholecalciferol 60000 IU + Calcium"},
            ],
            "drug_ingredients": [
                {"clinical_drug_id": "cd1", "ingredient_id": "i-vitd", "ingredient_name": "Cholecalciferol", "strength_raw": "60000 IU", "strength_mg": None, "normalized_value": "60000", "normalized_unit": "iu"},
                {"clinical_drug_id": "cd2", "ingredient_id": "i-vitd", "ingredient_name": "Cholecalciferol", "strength_raw": "60000 IU", "strength_mg": None, "normalized_value": "60000", "normalized_unit": "iu"},
            ],
            "direct_ingredients": [
                {"ingredient_id": "i-vitd", "ingredient_name": "Cholecalciferol"},
            ],
            "ingredient_interactions": [],
            "safety_advice": [],
            "food_interactions": [],
            "drug_interactions": [],
        }


def test_regimen_detects_non_mg_iu_duplicates_and_direct_ingredients() -> None:
    rules = ClinicalRulesEngine(_FakeDirectAndUnitRepo())  # type: ignore[arg-type]
    res = rules.check_regimen_safety(
        tenant_id=TENANT_A,
        user_subject=USER_A,
        presentation_ids=["p1", "p2"],
        clinical_drug_ids=[],
        ingredient_ids=["i-vitd"],
        patient_flags=[],
    )
    assert res["overall_risk_level"] == "high"
    assert len(res["duplicate_ingredients"]) == 1
    assert res["duplicate_ingredients"][0]["drug_count"] == 3


class _FakeRelRepo:
    def get_candidates_by_policy(self, **_kwargs):
        return {
            "presentation_id": "p-main",
            "clinical_drug_id": "cd-main",
            "redirected_from_merged_id": "p-old",
            "base_clinical_drug": {
                "clinical_drug_id": "cd-main",
                "abdm_generic_sctid": "372665008000000001",
                "canonical_name": "Paracetamol 650 mg Tablet",
                "dosage_form": "Tablet",
                "has_brand": True,
                "routes": [{"route_name": "Oral", "snomed_sctid": "26643006"}],
            },
            "policy_applied": "same_ingredients",
            "items": [
                {
                    "presentation_id": "p-eq",
                    "presentation_name": "Crocin 650 Tablet",
                    "brand_drug_name": "Crocin 650",
                    "source_code": "abdm",
                    "in_hospital_formulary": True,
                }
            ],
            "alternatives": [
                {
                    "presentation_id": "p-500",
                    "presentation_name": "Dolo 500 Tablet",
                    "salt_composition_display": "Paracetamol (500mg)",
                    "in_hospital_formulary": False,
                }
            ],
            "form_variants": [
                {
                    "presentation_id": "p-syp",
                    "presentation_name": "Dolo Syrup",
                    "dosage_form": "Syrup",
                    "release_characteristic": None,
                    "in_hospital_formulary": False,
                }
            ],
            "brand_family_siblings": [
                {
                    "presentation_id": "p-fam",
                    "presentation_name": "Doloplus Tablet",
                    "salt_composition_display": "Paracetamol + Ibuprofen",
                    "in_hospital_formulary": False,
                }
            ],
            "limit": 25,
            "offset": 0,
            "has_more": False,
        }

    def get_pack_variants(self, **_kwargs):
        return [
            {
                "presentation_id": "p-pack-10",
                "presentation_name": "Dolo 650 (10 Tab)",
                "pack_quantity": "10",
                "pack_unit": "tablets",
                "packaging_type": "strip",
                "in_hospital_formulary": True,
            }
        ]


def test_relationship_engine_edges_and_type_filtering() -> None:
    cfg = load_core_config({})
    cache = RedisCacheManager(FakeRedis())
    rel = RelationshipIntelligenceEngine(_FakeRelRepo(), AbdmHybridClient(cfg, cache))  # type: ignore[arg-type]

    all_edges = rel.get_relationships(
        tenant_id=TENANT_A,
        user_subject=USER_A,
        snapshot={"candidate_matching_policy": "strict_clinical_drug"},
        identifier="p-old",
        relationship_types=None,
        limit=25,
        offset=0,
    )
    types = [e["type"] for e in all_edges["items"]]
    assert types == [
        "BRAND_OF",
        "PACK_VARIANT_OF",
        "SAME_CLINICAL_COMPOSITION",
        "STRENGTH_VARIANT_OF",
        "DOSAGE_FORM_VARIANT_OF",
        "BRAND_FAMILY_SIBLING",
    ]
    assert all_edges["redirected_from_merged_id"] == "p-old"
    assert all_edges["items"][0]["routes"][0]["route_name"] == "Oral"

    filtered = rel.get_relationships(
        tenant_id=TENANT_A,
        user_subject=USER_A,
        snapshot={},
        identifier="p-main",
        relationship_types=["PACK_VARIANT_OF", "BRAND_OF"],
        limit=25,
        offset=0,
    )
    assert {e["type"] for e in filtered["items"]} == {"BRAND_OF", "PACK_VARIANT_OF"}


class _FakeFkDdiRepo:
    def fetch_regimen_clinical_data(self, **_kwargs):
        return {
            "resolved_drugs": [
                {"presentation_id": "p1", "clinical_drug_id": "cd1", "canonical_name": "Drug Alpha"},
                {"presentation_id": "p2", "clinical_drug_id": "cd2", "canonical_name": "Brand Beta"},
            ],
            "drug_ingredients": [
                {"clinical_drug_id": "cd1", "ingredient_id": "ing-1", "ingredient_name": "Salicylic Acid", "strength_mg": "100"},
                {"clinical_drug_id": "cd2", "ingredient_id": "ing-2", "ingredient_name": "Acenocoumarol", "strength_mg": "2"},
            ],
            "direct_ingredients": [],
            "ingredient_interactions": [],
            "safety_advice": [],
            "food_interactions": [],
            "drug_interactions": [
                {
                    "clinical_drug_id": "cd1",
                    "interacting_ingredient_id": "ing-2",
                    "interacting_clinical_drug_id": None,
                    "interacting_drug_name": "Oral Vitamin K Antagonist",
                    "severity": "major",
                    "effect": "Hemorrhage risk",
                    "advice": "Avoid combination",
                    "source_code": "abdm",
                }
            ],
        }


def test_regimen_safety_matches_typed_fk_ddi_before_text() -> None:
    rules = ClinicalRulesEngine(_FakeFkDdiRepo())  # type: ignore[arg-type]
    res = rules.check_regimen_safety(
        tenant_id=TENANT_A,
        user_subject=USER_A,
        presentation_ids=["p1", "p2"],
        clinical_drug_ids=[],
        ingredient_ids=[],
        patient_flags=[],
    )
    assert res["overall_risk_level"] == "high"
    assert len(res["matched_regimen_drug_interactions"]) == 1
    assert res["matched_regimen_drug_interactions"][0]["match_basis"] == "typed_foreign_key"


class _FakePrescriptionRepo:
    def fetch_regimen_clinical_data(self, **_kwargs):
        return {
            "resolved_drugs": [
                {"presentation_id": "p-cur", "presentation_name": "Calpol 500", "clinical_drug_id": "cd-cur", "canonical_name": "Paracetamol 500 mg Tablet"},
                {"presentation_id": "p-new", "presentation_name": "Combiflam", "clinical_drug_id": "cd-new", "canonical_name": "Ibuprofen 400 + Paracetamol 325"},
            ],
            "drug_ingredients": [
                {"clinical_drug_id": "cd-cur", "ingredient_id": "ing-pcm", "ingredient_name": "Paracetamol", "strength_mg": "500"},
                {"clinical_drug_id": "cd-new", "ingredient_id": "ing-ibu", "ingredient_name": "Ibuprofen", "strength_mg": "400"},
                {"clinical_drug_id": "cd-new", "ingredient_id": "ing-pcm", "ingredient_name": "Paracetamol", "strength_mg": "325"},
            ],
            "direct_ingredients": [],
            "ingredient_interactions": [],
            "ingredient_safety_advice": [
                {"ingredient_id": "ing-ibu", "ingredient_name": "Ibuprofen", "safety_type": "kidney", "status": "CAUTION", "description": "Use caution in renal impairment", "source_code": "abdm"}
            ],
            "safety_advice": [],
            "food_interactions": [],
            "drug_interactions": [],
            "formulary_readiness": [
                {"presentation_id": "p-new", "local_drug_code": "HOSP-COMB", "stock_qty": "0", "availability_status": "out_of_stock"}
            ],
        }


def test_check_prescription_flags_allergies_proposed_duplicates_and_stock() -> None:
    rules = ClinicalRulesEngine(_FakePrescriptionRepo())  # type: ignore[arg-type]
    out = rules.check_prescription(
        tenant_id=TENANT_A,
        user_subject=USER_A,
        current_presentation_ids=["p-cur"],
        proposed_presentation_ids=["p-new"],
        patient_flags=["kidney"],
        allergy_ingredients=["ibuprofen"],
        include_ingredient_safety=True,
    )
    assert out["overall_risk_level"] == "contraindicated"
    assert len(out["allergy_alerts"]) == 1
    assert out["allergy_alerts"][0]["involves_proposed"] is True
    assert out["duplicate_ingredients"][0]["involves_proposed"] is True
    assert out["ingredient_safety_alerts"][0]["evidence_scope"] == "ingredient_level"
    assert out["formulary_readiness"][0]["availability_status"] == "out_of_stock"


def test_text_ddi_uses_word_boundaries_and_marks_candidate_tier() -> None:
    from pharma_core.clinical_rules import _name_matches_regimen_target

    # Mid-word substring must NOT match
    assert _name_matches_regimen_target("stat", {"atorvastatin 10 mg tablet"}) is False
    assert _name_matches_regimen_target("azole", {"omeprazole 20 mg capsule"}) is False
    # Whole-word token DOES match
    assert _name_matches_regimen_target("warfarin", {"warfarin 5 mg tablet"}) is True

    class _FakeTextVsFkRepo:
        def fetch_regimen_clinical_data(self, **_kwargs):
            return {
                "resolved_drugs": [
                    {"presentation_id": "p1", "presentation_name": "Drug A", "clinical_drug_id": "cd1", "canonical_name": "Drug A Tablet"},
                    {"presentation_id": "p2", "presentation_name": "Warfarin 5mg", "clinical_drug_id": "cd2", "canonical_name": "Warfarin 5 mg Tablet"},
                ],
                "drug_ingredients": [],
                "direct_ingredients": [],
                "ingredient_interactions": [],
                "ingredient_safety_advice": [],
                "food_interactions": [],
                "drug_interactions": [
                    {
                        "clinical_drug_id": "cd1",
                        "interacting_clinical_drug_id": None,
                        "interacting_ingredient_id": None,
                        "interacting_drug_name": "Warfarin",
                        "severity": "moderate",
                        "effect": "INR increase",
                        "advice": "Monitor INR",
                        "source_code": "tata_1mg",
                    }
                ],
                "safety_advice": [],
                "hospital_formulary": [],
            }

    rules = ClinicalRulesEngine(_FakeTextVsFkRepo())  # type: ignore[arg-type]
    res = rules.check_regimen_safety(
        tenant_id=TENANT_A,
        user_subject=USER_A,
        presentation_ids=["p1", "p2"],
        clinical_drug_ids=[],
        ingredient_ids=[],
        patient_flags=[],
    )
    matched = res["matched_regimen_drug_interactions"]
    assert len(matched) == 1
    assert matched[0]["match_basis"] == "drug_name_match"
    assert matched[0]["match_confidence_tier"] == "text_candidate_match"
    assert matched[0]["is_candidate_match"] is True
    assert matched[0]["requires_clinical_review"] is True


def test_composition_search_generates_denominator_aware_sql() -> None:
    from pharma_core.repository import GoldV2Repository

    captured: list[tuple[str, list]] = []

    class _FakeDb:
        def query(self, sql, params=(), *, tenant_id=None, user_subject=None):
            captured.append((sql, list(params)))
            if "FROM gold.ingredients" in sql:
                return [{"id": "11111111-1111-1111-1111-111111111111"}]
            return []

    repo = GoldV2Repository(_FakeDb())  # type: ignore[arg-type]
    repo.search_medicines_by_composition(
        tenant_id=TENANT_A,
        user_subject=USER_A,
        ingredients=[
            {
                "identifier": "paracetamol",
                "strength_value": 125,
                "strength_unit": "mg",
                "denominator_value": 5,
                "denominator_unit": "mL",
            }
        ],
    )
    main_sql, main_params = captured[-1]
    assert "cdi_st.denominator_unit" in main_sql
    assert "cdi_st.denominator_value" in main_sql
    assert "ml" in main_params

    captured.clear()
    repo.search_medicines_by_composition(
        tenant_id=TENANT_A,
        user_subject=USER_A,
        ingredients=[{"identifier": "paracetamol", "strength_mg": 500}],
    )
    solid_sql, _ = captured[-1]
    assert "cdi_st.denominator_unit IS NULL" in solid_sql


def test_fetch_rolled_up_provenance_uses_bounded_limit_10_batch() -> None:
    """Verify rolled-up provenance uses bounded deterministic LIMIT 10 subqueries in one batched UNNEST query."""
    from pharma_core.repository import GoldV2Repository

    captured: list[tuple[str, list]] = []

    class _FakeDb:
        def query(self, sql, params=(), *, tenant_id=None, user_subject=None):
            captured.append((sql, list(params)))
            if "FROM UNNEST" in sql:
                return [
                    {
                        "clinical_drug_id": "11111111-1111-1111-1111-111111111111",
                        "abdm_brand_sctids": ["998877665544332211"],
                        "tata_1mg_ids": ["1mg_1", "1mg_2"],
                        "hospital_local_drug_codes": ["HOSP-1"],
                    }
                ]
            return []

    repo = GoldV2Repository(_FakeDb())  # type: ignore[arg-type]
    out = repo.fetch_rolled_up_provenance(
        tenant_id=TENANT_A,
        user_subject=USER_A,
        clinical_drug_ids=["11111111-1111-1111-1111-111111111111"],
    )
    assert out["by_clinical_drug"]["11111111-1111-1111-1111-111111111111"]["tata_1mg_ids"] == ["1mg_1", "1mg_2"]
    rollup_sql, rollup_params = captured[-1]
    assert "FROM UNNEST(%s::uuid[]) AS c(cid)" in rollup_sql
    assert rollup_sql.count("LIMIT 10") == 3
    assert "ORDER BY bd.abdm_brand_sctid::text ASC" in rollup_sql
    assert "ORDER BY so.legacy_medicine_id ASC" in rollup_sql
    assert "ORDER BY hl.local_drug_code ASC" in rollup_sql
    assert "gold.fn_can_access_source(so.source_id, so.data_classification)" in rollup_sql
    assert "hf.tenant_id = %s::uuid" in rollup_sql
    assert "ARRAY_AGG" not in rollup_sql
    assert rollup_params[0] == TENANT_A


def test_enrich_payload_provenance_does_not_leak_sibling_brand_ids_onto_presentations() -> None:
    """Presentation items inherit generic/SNOMED IDs only, never sibling brand 1mg/ABDM/hospital IDs."""
    from pharma_core.cache import RedisCacheManager
    from pharma_core.context import RequestContext, load_core_config
    from pharma_core.engine import MedicineIntelligenceEngine

    class _FakeRepo:
        def fetch_rolled_up_provenance(self, **_kwargs):
            return {
                "by_clinical_drug": {
                    "aaaaaaaa-1111-1111-1111-111111111111": {
                        "abdm_generic_sctid": "1145424008",
                        "snomed_dose_form_sctid": "421026006",
                        "snomed_ingredient_sctids": ["387531004"],
                        "snomed_route_sctids": ["26643006"],
                        "abdm_brand_sctid": "1050661000189101",
                        "abdm_brand_sctids": ["1050661000189101", "1319251000189100"],
                        "tata_1mg_id": "1mg_drug_470248",
                        "tata_1mg_ids": ["1mg_drug_1030780", "1mg_drug_470248"],
                        "hospital_local_drug_code": "HOSP-OTHER",
                        "hospital_local_drug_codes": ["HOSP-OTHER"],
                    }
                },
                "pres_to_cd": {},
            }

    cfg = load_core_config({"AUTH_REQUIRED": "false", "REDIS_ENABLED": "false"})
    engine = MedicineIntelligenceEngine(_FakeRepo(), RedisCacheManager(None), config=cfg)  # type: ignore[arg-type]
    ctx = RequestContext(tenant_id=TENANT_A, user_subject=USER_A)
    payload = {
        "items": [
            {
                "presentation_id": "56df7009-c808-5f99-ad27-ba587eb7ed08",
                "clinical_drug_id": "aaaaaaaa-1111-1111-1111-111111111111",
                "source_ids": {"tata_1mg_id": "1mg_drug_1030780", "abdm_generic_sctid": "1145424008"},
            }
        ]
    }
    enriched = engine._enrich_payload_provenance(ctx, payload)
    sids = enriched["items"][0]["source_ids"]
    assert sids["tata_1mg_id"] == "1mg_drug_1030780"
    assert sids["abdm_generic_sctid"] == "1145424008"
    assert sids["snomed_ingredient_sctids"] == ["387531004"]
    assert "abdm_brand_sctid" not in sids
    assert "abdm_brand_sctids" not in sids
    assert "tata_1mg_ids" not in sids
    assert "hospital_local_drug_code" not in sids
    assert "hospital_local_drug_codes" not in sids


