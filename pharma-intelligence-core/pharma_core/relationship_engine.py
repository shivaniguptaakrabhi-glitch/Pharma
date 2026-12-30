"""Policy-aware drug candidate resolution, typed relationship edges, and 1mg -> ABDM/SNOMED mapping."""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Sequence

from pharma_core.abdm_client import AbdmHybridClient
from pharma_core.abdm_persistence import AbdmLivePersister
from pharma_core.cache import RedisCacheManager
from pharma_core.normalization import string_similarity
from pharma_core.repository import GoldV2Repository
from pharma_core.trust_freshness import annotate_collection

ALL_RELATIONSHIP_TYPES: tuple[str, ...] = (
    "BRAND_OF",
    "HAS_INGREDIENT",
    "SAME_CLINICAL_COMPOSITION",
    "STRENGTH_VARIANT_OF",
    "DOSAGE_FORM_VARIANT_OF",
    "PACK_VARIANT_OF",
    "BRAND_FAMILY_SIBLING",
)


class RelationshipIntelligenceEngine:
    """Separates exact equivalents from strength/form/pack variants and maps brands to ABDM SCTIDs."""

    def __init__(
        self,
        repo: GoldV2Repository,
        abdm_client: AbdmHybridClient,
        *,
        abdm_persister: AbdmLivePersister | None = None,
        cache: RedisCacheManager | None = None,
    ) -> None:
        self._repo = repo
        self._abdm = abdm_client
        self._abdm_persister = abdm_persister
        self._cache = cache

    def resolve_candidates(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        snapshot: dict[str, Any],
        identifier: str,
        policy_override: str | None,
        limit: int,
        offset: int,
    ) -> dict[str, Any]:
        policy = policy_override or str(snapshot.get("candidate_matching_policy") or "strict_clinical_drug")
        raw = self._repo.get_candidates_by_policy(
            tenant_id=tenant_id,
            user_subject=user_subject,
            identifier=identifier,
            policy=policy,
            limit=limit,
            offset=offset,
        )
        annotated = annotate_collection(raw)
        if annotated.get("alternatives"):
            annotated["alternatives_disclaimer"] = (
                "Different-strength alternatives are NOT 1:1 interchangeable; prescriber review required."
            )
        if annotated.get("form_variants"):
            annotated["form_variants_disclaimer"] = (
                "Different dosage form or release characteristic; verify bioequivalence and dosing frequency."
            )
        if annotated.get("brand_family_siblings"):
            annotated["brand_family_disclaimer"] = (
                "Same brand family with potentially different strengths/forms or ingredients; verify exact salt before use."
            )
        return annotated

    def get_relationships(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        snapshot: dict[str, Any],
        identifier: str,
        relationship_types: Sequence[str] | None,
        limit: int,
        offset: int,
    ) -> dict[str, Any]:
        """Build typed directional relationship edges (BRAND_OF, SAME_CLINICAL_COMPOSITION, STRENGTH/FORM/PACK variants)."""
        want = {str(t).strip().upper() for t in (relationship_types or []) if str(t).strip()}
        cands = self.resolve_candidates(
            tenant_id=tenant_id,
            user_subject=user_subject,
            snapshot=snapshot,
            identifier=identifier,
            policy_override="same_ingredients",
            limit=limit,
            offset=offset,
        )
        pid = cands["presentation_id"]
        cid = cands["clinical_drug_id"]
        base_cd = cands.get("base_clinical_drug") or {}
        pack_rows = self._repo.get_pack_variants(
            tenant_id=tenant_id,
            user_subject=user_subject,
            presentation_id=pid,
            limit=limit,
            offset=offset,
        )

        edges: list[dict[str, Any]] = []

        def _should_add(edge_type: str) -> bool:
            return not want or edge_type in want

        if _should_add("BRAND_OF") and base_cd and bool(base_cd.get("has_brand")):
            edges.append(
                {
                    "type": "BRAND_OF",
                    "target_entity_type": "clinical_drug",
                    "target_id": cid,
                    "target_name": base_cd.get("canonical_name"),
                    "abdm_generic_sctid": base_cd.get("abdm_generic_sctid"),
                    "dosage_form": base_cd.get("dosage_form"),
                    "routes": base_cd.get("routes") or [],
                    "status": "approved",
                    "approval_status": "crosswalk_verified",
                    "evidence": {"rule_version": "2.1.0", "basis": "branded_drug_fk"},
                    "display_warning": None,
                }
            )

        if _should_add("HAS_INGREDIENT") and base_cd.get("ingredients"):
            for ing in base_cd.get("ingredients") or []:
                edges.append(
                    {
                        "type": "HAS_INGREDIENT",
                        "target_entity_type": "ingredient",
                        "target_id": ing.get("ingredient_id"),
                        "target_name": ing.get("ingredient_name"),
                        "snomed_sctid": ing.get("snomed_sctid"),
                        "strength_mg": ing.get("strength_mg"),
                        "status": "approved",
                        "approval_status": "catalog_fact",
                        "evidence": {"rule_version": "2.1.0", "basis": "clinical_drug_ingredients"},
                        "display_warning": None,
                    }
                )

        if _should_add("PACK_VARIANT_OF"):
            for pv in pack_rows:
                edges.append(
                    {
                        "type": "PACK_VARIANT_OF",
                        "target_entity_type": "presentation",
                        "target_id": pv["presentation_id"],
                        "target_name": pv["presentation_name"],
                        "pack_quantity": pv.get("pack_quantity"),
                        "pack_unit": pv.get("pack_unit"),
                        "packaging_type": pv.get("packaging_type"),
                        "in_hospital_formulary": bool(pv.get("in_hospital_formulary")),
                        "status": "approved",
                        "approval_status": "derived_from_clinical_drug",
                        "evidence": {"rule_version": "2.1.0", "basis": "shared_branded_and_clinical_drug"},
                        "display_warning": "Packaging or pack quantity difference only.",
                    }
                )

        if _should_add("SAME_CLINICAL_COMPOSITION"):
            for eq in cands.get("items") or []:
                edges.append(
                    {
                        "type": "SAME_CLINICAL_COMPOSITION",
                        "target_entity_type": "presentation",
                        "target_id": eq["presentation_id"],
                        "target_name": eq["presentation_name"],
                        "brand_drug_name": eq.get("brand_drug_name"),
                        "source_code": eq.get("source_code"),
                        "mrp": eq.get("mrp"),
                        "price_per_unit": eq.get("price_per_unit"),
                        "in_hospital_formulary": bool(eq.get("in_hospital_formulary")),
                        "status": "approved",
                        "approval_status": "derived_from_clinical_drug",
                        "evidence": {"rule_version": "2.1.0", "basis": "shared_clinical_drug_id"},
                        "display_warning": "Same active composition, strength, and form; verify clinical suitability.",
                    }
                )

        if _should_add("STRENGTH_VARIANT_OF"):
            for alt in cands.get("alternatives") or []:
                rc = alt.get("route_compatibility")
                edges.append(
                    {
                        "type": "STRENGTH_VARIANT_OF",
                        "target_entity_type": "presentation",
                        "target_id": alt["presentation_id"],
                        "target_name": alt["presentation_name"],
                        "salt_composition_display": alt.get("salt_composition_display"),
                        "in_hospital_formulary": bool(alt.get("in_hospital_formulary")),
                        "route_compatibility": rc,
                        "route_warning": alt.get("route_warning"),
                        "status": "derived",
                        "approval_status": "unverified_route_requires_review" if rc == "unknown_candidate_route" else "derived_unapproved",
                        "evidence": {"rule_version": "2.1.0", "basis": "same_ingredients_form_and_release"},
                        "display_warning": alt.get("route_warning") or "Different strength; not equivalent.",
                    }
                )

        if _should_add("DOSAGE_FORM_VARIANT_OF"):
            for fv in cands.get("form_variants") or []:
                rc = fv.get("route_compatibility")
                edges.append(
                    {
                        "type": "DOSAGE_FORM_VARIANT_OF",
                        "target_entity_type": "presentation",
                        "target_id": fv["presentation_id"],
                        "target_name": fv["presentation_name"],
                        "dosage_form": fv.get("dosage_form"),
                        "release_characteristic": fv.get("release_characteristic"),
                        "in_hospital_formulary": bool(fv.get("in_hospital_formulary")),
                        "route_compatibility": rc,
                        "route_warning": fv.get("route_warning"),
                        "status": "derived",
                        "approval_status": "unverified_route_requires_review" if rc == "unknown_candidate_route" else "derived_unapproved",
                        "evidence": {"rule_version": "2.1.0", "basis": "same_ingredients_different_form_or_release"},
                        "display_warning": fv.get("route_warning") or "Different dosage form or release profile.",
                    }
                )

        if _should_add("BRAND_FAMILY_SIBLING"):
            for sib in cands.get("brand_family_siblings") or []:
                edges.append(
                    {
                        "type": "BRAND_FAMILY_SIBLING",
                        "target_entity_type": "presentation",
                        "target_id": sib["presentation_id"],
                        "target_name": sib["presentation_name"],
                        "salt_composition_display": sib.get("salt_composition_display"),
                        "in_hospital_formulary": bool(sib.get("in_hospital_formulary")),
                        "status": "informational",
                        "approval_status": "informational_only",
                        "evidence": {"rule_version": "2.1.0", "basis": "shared_brand_family_id"},
                        "display_warning": "Same brand family only; may differ in strength or active ingredients.",
                    }
                )

        return {
            "presentation_id": pid,
            "clinical_drug_id": cid,
            "redirected_from_merged_id": cands.get("redirected_from_merged_id"),
            "relationship_types_filter": sorted(want) if want else list(ALL_RELATIONSHIP_TYPES),
            "items": edges,
            "limit": limit,
            "offset": offset,
            "has_more": bool(cands.get("has_more")),
        }

    def map_nomenclature(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        snapshot: dict[str, Any],
        identifier: str,
        include_abdm_live: bool | None = None,
    ) -> dict[str, Any]:
        """Resolve ABDM/SNOMED nomenclature links using crosswalk -> ingredient+strength+form matching -> ABDM live."""
        show_unverified = bool(snapshot.get("show_unverified_crosswalks", False))
        data = self._repo.get_nomenclature_mapping(
            tenant_id=tenant_id,
            user_subject=user_subject,
            identifier=identifier,
            show_unverified_crosswalks=show_unverified,
        )
        base_cd = data.get("clinical_drug") or {}
        base_name = str(base_cd.get("canonical_name") or "")
        base_form = str(base_cd.get("dosage_form") or "").strip().lower()
        base_strengths = base_cd.get("ing_strengths_mg") or []

        crosswalks = data.get("crosswalks") or []
        local_candidates = data.get("abdm_nomenclature_candidates") or []

        scored_candidates: list[dict[str, Any]] = []
        for cand in local_candidates:
            sim = string_similarity(base_name, str(cand.get("canonical_name") or ""))
            cand_form = str(cand.get("dosage_form") or "").strip().lower()
            form_bonus = 0.15 if (base_form and cand_form and base_form == cand_form) else 0.0

            cand_strengths = cand.get("ing_strengths_mg") or []
            strength_bonus = 0.0
            has_both_strengths = bool(base_strengths and cand_strengths and len(base_strengths) == len(cand_strengths))
            if has_both_strengths:
                try:
                    all_close = all(
                        b is not None
                        and c is not None
                        and abs(Decimal(str(b)) - Decimal(str(c)))
                        <= max(Decimal("0.01"), Decimal(str(b)) * Decimal("0.01"))
                        for b, c in zip(base_strengths, cand_strengths)
                    )
                    if all_close:
                        strength_bonus = 0.25
                except Exception:
                    strength_bonus = 0.0

            if has_both_strengths:
                conf = round(min(0.99, 0.45 + form_bonus + strength_bonus + sim * 0.14), 4)
            else:
                conf = round(min(0.95, 0.55 + form_bonus + sim * 0.25), 4)

            entry = dict(cand)
            entry.pop("ing_strengths_mg", None)
            entry["computed_confidence"] = conf
            entry["match_basis"] = (
                "exact_salt_strength_and_form"
                if (strength_bonus > 0 and form_bonus > 0)
                else "exact_ingredient_set_similarity"
            )
            scored_candidates.append(entry)

        scored_candidates.sort(key=lambda c: c["computed_confidence"], reverse=True)

        abdm_live_candidates: list[dict[str, Any]] = []
        abdm_status = "not_needed"
        allow_abdm_live = include_abdm_live is True or (include_abdm_live is None and self._abdm.enabled)
        if allow_abdm_live and not crosswalks and not base_cd.get("abdm_generic_sctid") and not scored_candidates and base_name:
            live = self._abdm.search_drugs(query=base_name, limit=5)
            abdm_status = live.status
            abdm_live_candidates = live.items
            if abdm_live_candidates and self._abdm_persister is not None and self._abdm_persister.enabled:
                abdm_live_candidates, persisted_count = self._abdm_persister.persist_items(abdm_live_candidates)
                if persisted_count > 0 and self._cache is not None:
                    self._cache.bump_catalog_epoch()

        return {
            "presentation_id": data["presentation_id"],
            "clinical_drug": base_cd,
            "verified_crosswalks": crosswalks,
            "suggested_abdm_mappings": scored_candidates,
            "abdm_live_suggestions": abdm_live_candidates,
            "abdm_live_status": abdm_status,
            "mapping_status": (
                "crosswalk_linked"
                if crosswalks or base_cd.get("abdm_generic_sctid")
                else ("local_candidate_matched" if scored_candidates else ("live_suggested" if abdm_live_candidates else "unmapped"))
            ),
        }
