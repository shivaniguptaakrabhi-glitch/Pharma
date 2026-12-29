"""Deterministic clinical rules engine for multi-drug regimens, duplicate salts, typed DDIs, and safety flags."""

from __future__ import annotations

from collections import defaultdict
from decimal import Decimal
import re
from typing import Any, Sequence

from pharma_core.repository import GoldV2Repository

_SEVERITY_RANK = {
    "contraindicated": 1,
    "life_threatening": 1,
    "life-threatening": 1,
    "major": 2,
    "severe": 2,
    "high": 2,
    "unsafe": 2,
    "moderate": 3,
    "medium": 3,
    "caution": 3,
    "consult_doctor": 3,
    "minor": 4,
    "low": 4,
    "safe": 5,
}

_PATIENT_FLAG_ALIASES = {
    "pregnant": "pregnancy",
    "pregnancy": "pregnancy",
    "lactating": "lactation",
    "breastfeeding": "lactation",
    "lactation": "lactation",
    "renal": "kidney",
    "renal_impairment": "kidney",
    "kidney_disease": "kidney",
    "kidney": "kidney",
    "hepatic": "liver",
    "hepatic_impairment": "liver",
    "liver_disease": "liver",
    "liver": "liver",
    "alcohol": "alcohol",
    "driving": "driving",
}


def _normalize_patient_flags(flags: Sequence[str] | None) -> set[str]:
    out: set[str] = set()
    for raw in flags or []:
        tok = str(raw or "").strip().lower().replace(" ", "_")
        if not tok:
            continue
        out.add(_PATIENT_FLAG_ALIASES.get(tok, tok))
    return out


def _severity_weight(raw: str | None) -> int:
    cleaned = str(raw or "").strip().lower()
    # Both missing and unknown severities default to moderate/caution (3), never minor/low (4).
    return _SEVERITY_RANK.get(cleaned, 3)


def _with_severity_status(row: dict[str, Any], field: str = "severity") -> dict[str, Any]:
    raw_sev = str(row.get(field) or "").strip().lower()
    is_known = raw_sev in _SEVERITY_RANK
    out = dict(row)
    out["severity_status"] = "known" if is_known else "unclassified"
    if not is_known:
        out["severity_warning"] = "Severity is missing or unclassified in source evidence; clinical review required."
    return out


def _name_matches_regimen_target(interacting_name: str, other_tokens: set[str]) -> bool:
    needle = re.sub(r"\s+", " ", interacting_name.strip().lower())
    if len(needle) < 3:
        return False
    pattern = re.compile(rf"(?<![a-z0-9]){re.escape(needle)}(?![a-z0-9])")
    return any(
        needle == tok or bool(pattern.search(tok))
        for tok in other_tokens
        if len(tok) >= 3
    )


class ClinicalRulesEngine:
    """Evaluates multi-medicine combinations for duplicate salts, typed/text DDIs, and condition safety."""

    def __init__(self, repo: GoldV2Repository) -> None:
        self._repo = repo

    def check_regimen_safety(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        presentation_ids: Sequence[str] = (),
        clinical_drug_ids: Sequence[str] = (),
        ingredient_ids: Sequence[str] = (),
        patient_flags: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        raw = self._repo.fetch_regimen_clinical_data(
            tenant_id=tenant_id,
            user_subject=user_subject,
            presentation_ids=list(presentation_ids),
            clinical_drug_ids=list(clinical_drug_ids),
            ingredient_ids=list(ingredient_ids),
        )
        return self._score_regimen_payload(raw, patient_flags=patient_flags)

    def _score_regimen_payload(
        self,
        raw: dict[str, Any],
        *,
        patient_flags: Sequence[str] | None = None,
    ) -> dict[str, Any]:

        ings_by_cd: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in raw["drug_ingredients"]:
            ings_by_cd[row["clinical_drug_id"]].append(row)

        by_ing: dict[str, dict[str, Any]] = {}
        cd_names = {d["clinical_drug_id"]: d["canonical_name"] for d in raw["resolved_drugs"] if d.get("clinical_drug_id")}

        def _add_occurrence(ing_row: dict[str, Any], occ: dict[str, Any]) -> None:
            ing_id = ing_row["ingredient_id"]
            bucket = by_ing.setdefault(
                ing_id,
                {
                    "ingredient_id": ing_id,
                    "ingredient_name": ing_row["ingredient_name"],
                    "snomed_sctid": ing_row.get("snomed_sctid"),
                    "occurrences": [],
                    "total_strength_mg": Decimal("0"),
                    "has_all_mg": True,
                    "norm_units": set(),
                    "total_norm_val": Decimal("0"),
                    "has_all_norm": True,
                },
            )
            bucket["occurrences"].append(occ)
            if ing_row.get("strength_mg") is not None:
                bucket["total_strength_mg"] += Decimal(str(ing_row["strength_mg"]))
            else:
                bucket["has_all_mg"] = False

            n_val = ing_row.get("normalized_value") or ing_row.get("strength_value")
            n_unit = ing_row.get("normalized_unit") or ing_row.get("strength_unit")
            if n_val is not None and n_unit:
                bucket["norm_units"].add(str(n_unit).lower())
                bucket["total_norm_val"] += Decimal(str(n_val))
            else:
                bucket["has_all_norm"] = False

        # 1. Expand selected presentations / clinical_drugs + standalone ingredient_ids
        for med in raw["resolved_drugs"]:
            cid = med.get("clinical_drug_id")
            if not cid:
                continue
            for row in ings_by_cd.get(cid, []):
                _add_occurrence(
                    row,
                    {
                        "presentation_id": med.get("presentation_id"),
                        "presentation_name": med.get("presentation_name"),
                        "clinical_drug_id": cid,
                        "canonical_name": med.get("canonical_name"),
                        "strength_raw": row.get("strength_raw"),
                        "strength_mg": row.get("strength_mg"),
                    },
                )

        for direct_ing in raw.get("direct_ingredients") or []:
            _add_occurrence(
                direct_ing,
                {
                    "presentation_id": None,
                    "presentation_name": None,
                    "clinical_drug_id": None,
                    "canonical_name": direct_ing["ingredient_name"],
                    "strength_raw": None,
                    "strength_mg": None,
                },
            )

        duplicate_ingredients = []
        for v in by_ing.values():
            if len(v["occurrences"]) <= 1:
                continue
            combined_norm = (
                {"value": str(v["total_norm_val"]), "unit": next(iter(v["norm_units"]))}
                if (not v["has_all_mg"] and v["has_all_norm"] and len(v["norm_units"]) == 1)
                else None
            )
            duplicate_ingredients.append(
                {
                    "ingredient_id": v["ingredient_id"],
                    "ingredient_name": v["ingredient_name"],
                    "snomed_sctid": v["snomed_sctid"],
                    "drug_count": len(v["occurrences"]),
                    "combined_strength_mg": str(v["total_strength_mg"]) if v["has_all_mg"] else None,
                    "combined_strength_normalized": combined_norm,
                    "severity": "major",
                    "alert": f"Duplicate active ingredient '{v['ingredient_name']}' detected across {len(v['occurrences'])} items.",
                    "drugs": v["occurrences"],
                }
            )

        # 2. Pairwise ingredient interactions (canonical A < B)
        ing_interactions = sorted(
            (_with_severity_status(x) for x in raw["ingredient_interactions"]),
            key=lambda x: _severity_weight(x.get("severity")),
        )

        # 3. Context-aware clinical-drug safety advice & food/drug interactions
        norm_flags = _normalize_patient_flags(patient_flags)
        safety_alerts: list[dict[str, Any]] = []
        for sa in raw["safety_advice"]:
            itype = str(sa.get("interaction_type") or "").strip().lower()
            status = str(sa.get("status") or "").strip().upper()
            flag_matched = itype in norm_flags if norm_flags else True
            if flag_matched or status in {"UNSAFE", "CONTRAINDICATED"}:
                safety_alerts.append(
                    {
                        "clinical_drug_id": sa["clinical_drug_id"],
                        "canonical_name": cd_names.get(sa["clinical_drug_id"]),
                        "interaction_type": sa["interaction_type"],
                        "status": sa.get("status"),
                        "description": sa.get("description"),
                        "source_code": sa.get("source_code"),
                        "matched_patient_flag": itype in norm_flags,
                    }
                )
        for med in raw["resolved_drugs"]:
            cid = med.get("clinical_drug_id")
            if not cid:
                continue
            contra = str(med.get("contraindication") or "").strip()
            if contra:
                contra_l = contra.lower()
                flag_hit = any(
                    (f == "liver" and ("hepatic" in contra_l or "liver" in contra_l))
                    or (f == "kidney" and ("renal" in contra_l or "kidney" in contra_l))
                    or (f == "pregnancy" and "pregnan" in contra_l)
                    or (f == "lactation" and ("lactat" in contra_l or "breast" in contra_l))
                    or (f in contra_l)
                    for f in norm_flags
                )
                safety_alerts.append(
                    {
                        "clinical_drug_id": cid,
                        "canonical_name": cd_names.get(cid),
                        "interaction_type": "abdm_contraindication",
                        "status": "CONTRAINDICATED" if flag_hit else "CAUTION",
                        "description": contra,
                        "source_code": "abdm",
                        "matched_patient_flag": flag_hit,
                    }
                )
        safety_alerts.sort(key=lambda x: (not x["matched_patient_flag"], _severity_weight(x.get("status"))))

        food_alerts = [
            {
                **fi,
                "canonical_name": cd_names.get(fi["clinical_drug_id"]),
                "matched_patient_flag": str(fi.get("factor") or "").strip().lower() in norm_flags,
            }
            for fi in raw["food_interactions"]
        ]

        # 4. Match clinical_drug_interactions by typed UUID FKs FIRST, then interacting_drug_name text fallback
        tokens_by_cd: dict[str, set[str]] = defaultdict(set)
        all_tokens_global: set[str] = set()
        ing_ids_by_cd: dict[str, set[str]] = defaultdict(set)
        all_ing_ids_global: set[str] = set()
        all_cd_ids_global: set[str] = set(cd_names.keys())

        for med in raw["resolved_drugs"]:
            cid = med.get("clinical_drug_id")
            if cid:
                for col in ("canonical_name", "presentation_name"):
                    if med.get(col):
                        tok = str(med[col]).strip().lower()
                        tokens_by_cd[cid].add(tok)
                        all_tokens_global.add(tok)
                for row in ings_by_cd.get(cid, []):
                    ing_ids_by_cd[cid].add(row["ingredient_id"])
                    all_ing_ids_global.add(row["ingredient_id"])
                    tok = str(row["ingredient_name"]).strip().lower()
                    tokens_by_cd[cid].add(tok)
                    all_tokens_global.add(tok)
        for direct_ing in raw.get("direct_ingredients") or []:
            all_ing_ids_global.add(direct_ing["ingredient_id"])
            all_tokens_global.add(str(direct_ing["ingredient_name"]).strip().lower())

        matched_drug_interactions: list[dict[str, Any]] = []
        drug_alerts: list[dict[str, Any]] = []
        for di in raw["drug_interactions"]:
            cid = di["clinical_drug_id"]
            other_cd_ids = all_cd_ids_global - {cid}
            other_ing_ids = all_ing_ids_global - ing_ids_by_cd.get(cid, set())
            other_tokens = all_tokens_global - tokens_by_cd.get(cid, set())

            fk_cd = di.get("interacting_clinical_drug_id")
            fk_ing = di.get("interacting_ingredient_id")
            matched_by_fk = bool((fk_cd and fk_cd in other_cd_ids) or (fk_ing and fk_ing in other_ing_ids))
            matched_by_text = _name_matches_regimen_target(str(di.get("interacting_drug_name") or ""), other_tokens)

            entry = {
                **di,
                "canonical_name": cd_names.get(cid),
                "match_basis": "typed_foreign_key" if matched_by_fk else ("drug_name_match" if matched_by_text else None),
                "match_confidence_tier": (
                    "validated_typed_match"
                    if matched_by_fk
                    else ("text_candidate_match" if matched_by_text else None)
                ),
                "is_candidate_match": bool(not matched_by_fk and matched_by_text),
                "requires_clinical_review": bool(not matched_by_fk and matched_by_text)
                or bool(di.get("requires_clinical_review")),
            }
            drug_alerts.append(entry)
            if matched_by_fk or matched_by_text:
                matched_drug_interactions.append(entry)

        matched_drug_interactions.sort(key=lambda x: _severity_weight(x.get("severity")))

        highest_rank = 5
        if duplicate_ingredients:
            highest_rank = min(highest_rank, 2)
        for ii in ing_interactions:
            highest_rank = min(highest_rank, _severity_weight(ii.get("severity")))
        for mdi in matched_drug_interactions:
            highest_rank = min(highest_rank, _severity_weight(mdi.get("severity")))
        for sa in safety_alerts:
            if sa.get("matched_patient_flag"):
                highest_rank = min(highest_rank, _severity_weight(sa.get("status")))

        risk_level = (
            "contraindicated"
            if highest_rank == 1
            else ("high" if highest_rank == 2 else ("moderate" if highest_rank == 3 else "low"))
        )

        return {
            "resolved_medicines": raw["resolved_drugs"],
            "patient_flags": sorted(norm_flags),
            "overall_risk_level": risk_level,
            "duplicate_ingredients": duplicate_ingredients,
            "ingredient_interactions": ing_interactions,
            "matched_regimen_drug_interactions": matched_drug_interactions,
            "safety_alerts": safety_alerts,
            "food_interactions": food_alerts,
            "drug_interaction_notes": drug_alerts,
        }

    def check_prescription(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        current_presentation_ids: Sequence[str] = (),
        current_clinical_drug_ids: Sequence[str] = (),
        current_ingredient_ids: Sequence[str] = (),
        proposed_presentation_ids: Sequence[str] = (),
        proposed_clinical_drug_ids: Sequence[str] = (),
        proposed_ingredient_ids: Sequence[str] = (),
        patient_flags: Sequence[str] | None = None,
        allergy_ingredients: Sequence[str] | None = None,
        include_ingredient_safety: bool = True,
    ) -> dict[str, Any]:
        """Full CDS check comparing current vs proposed medications, allergies, ingredient advisories, and hospital stock."""
        all_pres = sorted(set(current_presentation_ids) | set(proposed_presentation_ids))
        all_cds = sorted(set(current_clinical_drug_ids) | set(proposed_clinical_drug_ids))
        all_ings = sorted(set(current_ingredient_ids) | set(proposed_ingredient_ids))

        raw = self._repo.fetch_regimen_clinical_data(
            tenant_id=tenant_id,
            user_subject=user_subject,
            presentation_ids=all_pres,
            clinical_drug_ids=all_cds,
            ingredient_ids=all_ings,
        )
        base = self._evaluate_raw_regimen(raw, patient_flags=patient_flags)

        proposed_pres_set = set(proposed_presentation_ids)
        proposed_cd_set = set(proposed_clinical_drug_ids)
        proposed_ing_set = set(proposed_ingredient_ids)
        for med in raw.get("resolved_drugs") or []:
            if med.get("presentation_id") in proposed_pres_set and med.get("clinical_drug_id"):
                proposed_cd_set.add(med["clinical_drug_id"])

        for row in raw.get("drug_ingredients") or []:
            if row.get("clinical_drug_id") in proposed_cd_set and row.get("ingredient_id"):
                proposed_ing_set.add(row["ingredient_id"])

        # 1. Tag duplicate ingredients & interactions introduced by newly proposed items
        for dup in base["duplicate_ingredients"]:
            dup["involves_proposed"] = any(
                (d.get("presentation_id") in proposed_pres_set)
                or (d.get("clinical_drug_id") in proposed_cd_set)
                or (dup["ingredient_id"] in proposed_ing_set)
                for d in dup.get("drugs") or []
            )
        for ii in base["ingredient_interactions"]:
            ii["involves_proposed"] = (
                ii.get("ingredient_a_id") in proposed_ing_set or ii.get("ingredient_b_id") in proposed_ing_set
            )
        for mdi in base["matched_regimen_drug_interactions"]:
            mdi["involves_proposed"] = (
                mdi.get("clinical_drug_id") in proposed_cd_set
                or mdi.get("interacting_clinical_drug_id") in proposed_cd_set
                or mdi.get("interacting_ingredient_id") in proposed_ing_set
            )

        # 2. Allergy screening across all dissected active salts (drug + direct ingredient inputs)
        norm_allergies = [str(a).strip().lower() for a in (allergy_ingredients or []) if str(a).strip()]
        allergy_alerts: list[dict[str, Any]] = []
        if norm_allergies:
            seen_allergy_keys: set[tuple[str, str]] = set()
            all_ing_rows = list(raw.get("drug_ingredients") or []) + list(raw.get("direct_ingredients") or [])
            for row in all_ing_rows:
                iid = str(row.get("ingredient_id") or "")
                iname = str(row.get("ingredient_name") or "").strip().lower()
                for allergen in norm_allergies:
                    if allergen == iid.lower() or (len(allergen) >= 3 and (allergen in iname or iname in allergen)):
                        cd_id = str(row.get("clinical_drug_id") or "")
                        key = (cd_id, iid)
                        if key not in seen_allergy_keys:
                            seen_allergy_keys.add(key)
                            allergy_alerts.append(
                                {
                                    "severity": "contraindicated",
                                    "matched_allergen": allergen,
                                    "ingredient_id": iid,
                                    "ingredient_name": row.get("ingredient_name"),
                                    "clinical_drug_id": row.get("clinical_drug_id"),
                                    "involves_proposed": (cd_id in proposed_cd_set) or (iid in proposed_ing_set),
                                    "alert": f"Patient allergy '{allergen}' matches active salt '{row.get('ingredient_name')}'.",
                                }
                            )

        # 3. Ingredient-level safety advice (explicitly separated from clinical-drug level)
        norm_flags = set(base["patient_flags"])
        ingredient_safety_alerts: list[dict[str, Any]] = []
        if include_ingredient_safety:
            for isa in raw.get("ingredient_safety_advice") or []:
                stype = str(isa.get("safety_type") or "").strip().lower()
                status = str(isa.get("status") or "").strip().upper()
                flag_matched = stype in norm_flags if norm_flags else True
                if flag_matched or status in {"UNSAFE", "CONTRAINDICATED"}:
                    ingredient_safety_alerts.append(
                        {
                            "evidence_scope": "ingredient_level",
                            "ingredient_id": isa.get("ingredient_id"),
                            "ingredient_name": isa.get("ingredient_name"),
                            "safety_type": isa.get("safety_type"),
                            "status": isa.get("status"),
                            "description": isa.get("description"),
                            "source_code": isa.get("source_code"),
                            "matched_patient_flag": stype in norm_flags,
                        }
                    )

        risk_level = base["overall_risk_level"]
        if allergy_alerts:
            risk_level = "contraindicated"
        else:
            highest_rank = 1 if risk_level == "contraindicated" else (2 if risk_level == "high" else (3 if risk_level == "moderate" else 5))
            for isa in ingredient_safety_alerts:
                if isa.get("matched_patient_flag"):
                    highest_rank = min(highest_rank, _severity_weight(isa.get("status")))
            risk_level = (
                "contraindicated"
                if highest_rank == 1
                else ("high" if highest_rank == 2 else ("moderate" if highest_rank == 3 else "low"))
            )

        base["overall_risk_level"] = risk_level
        base["allergy_alerts"] = allergy_alerts
        base["ingredient_safety_alerts"] = ingredient_safety_alerts
        base["formulary_readiness"] = raw.get("formulary_readiness") or []
        return base

    def _evaluate_raw_regimen(
        self,
        raw: dict[str, Any],
        *,
        patient_flags: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        # Re-used by check_regimen_safety and check_prescription without re-querying.
        return self._score_regimen_payload(raw, patient_flags=patient_flags)
