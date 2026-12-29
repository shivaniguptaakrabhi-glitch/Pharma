"""Extended Gold v2 catalog, clinical-drug, terminology, formulary, substitution, and audit queries."""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Sequence

from pharma_core.errors import NotFoundError, ValidationError
from pharma_core.normalization import escape_like, parse_uuid_or_none

_MAX_PG_BIGINT = 9_223_372_036_854_775_807


def _parse_sctid_int(raw: str) -> int | None:
    s = str(raw or "").strip()
    if not s.isdigit() or len(s) > 19:
        return None
    val = int(s)
    return val if 1 <= val <= _MAX_PG_BIGINT else None


class CatalogQueriesMixin:
    """Mixin on GoldV2Repository exposing production clinical, terminology, substitution, and audit queries."""

    def autocomplete_medicines(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        q: str,
        sources: Sequence[str] | None = None,
        fuzzy_threshold: float = 0.22,
        show_unverified_crosswalks: bool = False,
        limit: int = 10,
    ) -> dict[str, Any]:
        """Lightweight formulary-prioritized typeahead pick list for prescribing workflows."""
        raw = self.search_medicines(
            tenant_id=tenant_id,
            user_subject=user_subject,
            q=q,
            dosage_form=None,
            availability_status=None,
            prescription_required=None,
            sources=sources,
            fuzzy_threshold=fuzzy_threshold,
            show_unverified_crosswalks=show_unverified_crosswalks,
            limit=min(50, max(limit * 2, 20)),
            offset=0,
            decoded_cursor=None,
        )
        rows = list(raw.get("items") or [])
        rows.sort(
            key=lambda r: (
                0 if r.get("hospital_formulary_id") is not None else 1,
                0 if (r.get("hospital_availability_status") or "").lower() == "in_stock" else 1,
                -float(r.get("match_score") or 0.0),
                str(r.get("presentation_name") or ""),
            )
        )
        suggestions = [
            {
                "presentation_id": r.get("presentation_id"),
                "clinical_drug_id": r.get("clinical_drug_id"),
                "display_name": r.get("presentation_name") or r.get("canonical_name"),
                "canonical_name": r.get("canonical_name"),
                "salt_composition_display": r.get("salt_composition_display"),
                "dosage_form": r.get("dosage_form"),
                "abdm_generic_sctid": r.get("abdm_generic_sctid"),
                "prescription_required": r.get("prescription_required"),
                "in_hospital_formulary": r.get("hospital_formulary_id") is not None,
                "hospital_formulary_id": r.get("hospital_formulary_id"),
                "hospital_local_drug_code": r.get("hospital_local_drug_code"),
                "hospital_stock_qty": r.get("hospital_stock_qty"),
                "hospital_availability_status": r.get("hospital_availability_status"),
                "hospital_mrp": r.get("hospital_mrp"),
                "mrp": r.get("mrp"),
                "source_code": r.get("source_code"),
                "match_score": r.get("match_score"),
                "match_reason": r.get("match_reason"),
            }
            for r in rows[:limit]
        ]
        return {"query": q, "items": suggestions, "limit": limit, "has_more": len(rows) > limit}

    def _resolve_clinical_drug_id(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        identifier: str,
    ) -> tuple[str, str | None]:
        as_uuid = parse_uuid_or_none(identifier)
        found: str | None = None
        if as_uuid is not None:
            rows = self._q(
                f"SELECT clinical_drug_id::text AS cid FROM {self.g}.clinical_drugs WHERE clinical_drug_id = %s::uuid LIMIT 1",
                (as_uuid,),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )
            if rows:
                found = rows[0]["cid"]
        else:
            sctid = _parse_sctid_int(identifier)
            if sctid is not None:
                rows = self._q(
                    f"SELECT clinical_drug_id::text AS cid FROM {self.g}.clinical_drugs WHERE abdm_generic_sctid = %s LIMIT 1",
                    (sctid,),
                    tenant_id=tenant_id,
                    user_subject=user_subject,
                )
                if rows:
                    found = rows[0]["cid"]
        if found is None:
            raise NotFoundError(f"Clinical drug '{identifier}' not found.")
        return self._follow_merge_chain(
            tenant_id=tenant_id,
            user_subject=user_subject,
            table="clinical_drugs",
            id_col="clinical_drug_id",
            target_id=found,
        )

    def list_clinical_drugs(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        q: str | None = None,
        dosage_form: str | None = None,
        route: str | None = None,
        release_characteristic: str | None = None,
        ingredient_count: int | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> dict[str, Any]:
        """List or search canonical generic clinical drugs with routes and active presentation counts."""
        filters: list[str] = ["cd.status = 'active'"]
        params: list[Any] = []
        if q:
            sctid = _parse_sctid_int(q)
            pat = f"%{escape_like(q)}%"
            low = q.lower()
            if sctid is not None:
                filters.append(
                    "(cd.abdm_generic_sctid = %s OR cd.canonical_name ILIKE %s ESCAPE '\\' "
                    "OR COALESCE(cd.salt_composition_display, '') ILIKE %s ESCAPE '\\')"
                )
                params.extend([sctid, pat, pat])
            else:
                filters.append(
                    "(cd.canonical_name ILIKE %s ESCAPE '\\' "
                    "OR COALESCE(cd.salt_composition_display, '') ILIKE %s ESCAPE '\\' "
                    "OR similarity(LOWER(cd.canonical_name), %s) >= 0.22)"
                )
                params.extend([pat, pat, low])
        if dosage_form:
            filters.append("LOWER(COALESCE(df.name, '')) = LOWER(%s)")
            params.append(dosage_form)
        if route:
            filters.append(
                f"EXISTS (SELECT 1 FROM {self.g}.clinical_drug_routes cdr_f "
                f"JOIN {self.g}.routes_of_administration r_f ON r_f.route_id = cdr_f.route_id "
                f"WHERE cdr_f.clinical_drug_id = cd.clinical_drug_id AND LOWER(r_f.name) = LOWER(%s))"
            )
            params.append(route)
        if release_characteristic:
            filters.append("LOWER(COALESCE(cd.release_characteristic, '')) = LOWER(%s)")
            params.append(release_characteristic)
        if ingredient_count is not None:
            filters.append("cd.ingredient_count = %s")
            params.append(ingredient_count)

        params.extend([limit + 1, offset])
        rows = self._q(
            f"""
            SELECT
                cd.clinical_drug_id::text AS clinical_drug_id,
                cd.abdm_generic_sctid::TEXT AS abdm_generic_sctid,
                cd.canonical_name,
                cd.salt_composition_display,
                cd.ingredient_count,
                df.name AS dosage_form,
                df.snomed_sctid::TEXT AS dosage_form_sctid,
                cd.release_characteristic,
                cd.therapeutic_role,
                cd.abdm_classification,
                cd.snomed_edition,
                cd.snomed_release_version,
                cd.snomed_effective_time,
                cd.snomed_is_active,
                s.source_code,
                COALESCE((
                    SELECT ARRAY_AGG(r.name ORDER BY r.name)
                    FROM {self.g}.clinical_drug_routes cdr
                    JOIN {self.g}.routes_of_administration r ON r.route_id = cdr.route_id
                    WHERE cdr.clinical_drug_id = cd.clinical_drug_id
                ), ARRAY[]::text[]) AS routes,
                (
                    SELECT COUNT(*)
                    FROM {self.g}.presentations p
                    WHERE p.clinical_drug_id = cd.clinical_drug_id AND p.status = 'active'
                ) AS presentation_count,
                EXISTS (
                    SELECT 1 FROM {self.g}.hospital_formulary hf
                    WHERE hf.tenant_id = {self.g}.fn_current_tenant_id()
                      AND hf.is_active = TRUE
                      AND hf.clinical_drug_id = cd.clinical_drug_id
                ) AS in_hospital_formulary
            FROM {self.g}.clinical_drugs cd
            LEFT JOIN {self.g}.dose_forms df ON df.dose_form_id = cd.dose_form_id
            JOIN {self.g}.sources s ON s.source_id = cd.source_id
            WHERE {' AND '.join(filters)}
            ORDER BY cd.canonical_name ASC, cd.clinical_drug_id ASC
            LIMIT %s OFFSET %s
            """,
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {"items": rows[:limit], "limit": limit, "offset": offset, "has_more": len(rows) > limit}

    def get_clinical_drug_detail(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        identifier: str,
    ) -> dict[str, Any]:
        """Return full generic clinical monograph including ingredients, routes, safety evidence, and packs."""
        cid, redirected_from = self._resolve_clinical_drug_id(
            tenant_id=tenant_id,
            user_subject=user_subject,
            identifier=identifier,
        )
        rows = self._q(
            f"""
            SELECT
                cd.clinical_drug_id::text AS clinical_drug_id,
                cd.abdm_generic_sctid::TEXT AS abdm_generic_sctid,
                cd.canonical_name,
                cd.salt_composition_display,
                cd.ingredient_count,
                df.dose_form_id::text AS dose_form_id,
                df.name AS dosage_form,
                df.snomed_sctid::TEXT AS dosage_form_sctid,
                cd.release_characteristic,
                cd.therapeutic_role,
                cd.indication,
                cd.contraindication,
                cd.abdm_classification,
                cd.regulatory_source,
                cd.snomed_edition,
                cd.snomed_release_version,
                cd.snomed_effective_time,
                cd.snomed_is_active,
                cd.status,
                s.source_code
            FROM {self.g}.clinical_drugs cd
            LEFT JOIN {self.g}.dose_forms df ON df.dose_form_id = cd.dose_form_id
            JOIN {self.g}.sources s ON s.source_id = cd.source_id
            WHERE cd.clinical_drug_id = %s::uuid
            LIMIT 1
            """,
            (cid,),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        if not rows:
            raise NotFoundError(f"Clinical drug '{identifier}' not found.")
        detail = dict(rows[0])
        if redirected_from:
            detail["redirected_from_merged_id"] = redirected_from

        detail["ingredients"] = self._q(
            f"""
            SELECT
                cdi.ingredient_id::text AS ingredient_id, i.snomed_sctid::TEXT AS snomed_sctid,
                cdi.ingredient_order, cdi.ingredient_name, i.ingredient_slug,
                cdi.strength_raw, cdi.strength_value, cdi.strength_unit,
                cdi.strength_mg, cdi.normalized_value, cdi.normalized_unit,
                cdi.denominator_value, cdi.denominator_unit
            FROM {self.g}.clinical_drug_ingredients cdi
            JOIN {self.g}.ingredients i ON i.ingredient_id = cdi.ingredient_id
            WHERE cdi.clinical_drug_id = %s::uuid
            ORDER BY cdi.ingredient_order ASC
            """,
            (cid,),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        detail["routes"] = self.get_clinical_drug_routes(
            tenant_id=tenant_id,
            user_subject=user_subject,
            clinical_drug_id=cid,
        )
        detail["uses"] = self._q(
            f"SELECT u.use_text, s.source_code FROM {self.g}.clinical_drug_uses u "
            f"JOIN {self.g}.sources s ON s.source_id = u.source_id "
            f"WHERE u.clinical_drug_id = %s::uuid ORDER BY u.use_order ASC",
            (cid,),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        detail["warnings"] = self._q(
            f"SELECT w.warning_text, s.source_code FROM {self.g}.clinical_drug_warnings w "
            f"JOIN {self.g}.sources s ON s.source_id = w.source_id "
            f"WHERE w.clinical_drug_id = %s::uuid ORDER BY w.warning_order ASC",
            (cid,),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        detail["side_effects"] = self._q(
            f"SELECT se.side_effect_text, s.source_code FROM {self.g}.clinical_drug_side_effects se "
            f"JOIN {self.g}.sources s ON s.source_id = se.source_id "
            f"WHERE se.clinical_drug_id = %s::uuid ORDER BY se.side_effect_order ASC",
            (cid,),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        detail["safety_advice"] = self._q(
            f"SELECT sa.interaction_type, sa.status, sa.description, s.source_code "
            f"FROM {self.g}.clinical_drug_safety_advice sa "
            f"JOIN {self.g}.sources s ON s.source_id = sa.source_id "
            f"WHERE sa.clinical_drug_id = %s::uuid AND sa.is_current = TRUE ORDER BY sa.interaction_type ASC",
            (cid,),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        detail["drug_interactions"] = self._q(
            f"SELECT di.interacting_ingredient_id::text, di.interacting_clinical_drug_id::text, "
            f"di.interacting_drug_name, di.severity, di.route, di.effect, di.advice, s.source_code "
            f"FROM {self.g}.clinical_drug_interactions di "
            f"JOIN {self.g}.sources s ON s.source_id = di.source_id "
            f"WHERE di.clinical_drug_id = %s::uuid ORDER BY di.interaction_order ASC",
            (cid,),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        detail["food_interactions"] = self._q(
            f"SELECT fi.factor, fi.severity, fi.effect, fi.advice, s.source_code "
            f"FROM {self.g}.clinical_drug_food_interactions fi "
            f"JOIN {self.g}.sources s ON s.source_id = fi.source_id "
            f"WHERE fi.clinical_drug_id = %s::uuid ORDER BY fi.factor ASC",
            (cid,),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        detail["hospital_formulary_links"] = self._q(
            f"""
            SELECT
                hf.formulary_id::text AS formulary_id, hf.local_drug_code, hf.local_name,
                hf.presentation_id::text AS presentation_id, hf.formulary_status,
                hps.mrp, hps.stock_qty, hps.availability_status
            FROM {self.g}.hospital_formulary hf
            LEFT JOIN {self.g}.hospital_pricing_stock hps
              ON hps.tenant_id = hf.tenant_id AND hps.formulary_id = hf.formulary_id
            WHERE hf.tenant_id = {self.g}.fn_current_tenant_id()
              AND hf.is_active = TRUE
              AND hf.clinical_drug_id = %s::uuid
            ORDER BY hf.local_name ASC
            """,
            (cid,),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        pres_bundle = self.get_clinical_drug_presentations(
            tenant_id=tenant_id,
            user_subject=user_subject,
            identifier=cid,
            sources=None,
            limit=25,
            offset=0,
        )
        detail["presentations"] = pres_bundle["items"]
        return detail

    def get_clinical_drug_presentations(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        identifier: str,
        sources: Sequence[str] | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> dict[str, Any]:
        """List active commercial branded/generic presentations for a canonical clinical drug."""
        cid, redirected_from = self._resolve_clinical_drug_id(
            tenant_id=tenant_id,
            user_subject=user_subject,
            identifier=identifier,
        )
        filters = ["am.clinical_drug_id = %s::uuid"]
        params: list[Any] = [cid]
        src_clause, src_params = self._build_source_scope_clause(sources, alias="am")
        if src_clause:
            filters.append(src_clause)
            params.extend(src_params)
        params.extend([limit + 1, offset])
        rows = self._q(
            f"""
            SELECT
                am.presentation_id, am.presentation_name, am.clinical_drug_id,
                am.branded_drug_id, am.brand_drug_name, am.abdm_brand_sctid,
                am.manufacturer_name, am.marketer_name, am.gtin_ean,
                am.pack_quantity, am.pack_unit, am.packaging_type, am.prescription_required,
                am.offer_id, am.legacy_medicine_id, am.source_code, am.mrp, am.price_per_unit,
                am.price_currency, am.availability_status, am.fresh_until, am.verification_status,
                am.hospital_formulary_id, am.hospital_local_drug_code, am.hospital_mrp,
                am.hospital_stock_qty, am.hospital_availability_status
            FROM {self.g}.api_medicines am
            WHERE {' AND '.join(filters)}
            ORDER BY (am.hospital_formulary_id IS NOT NULL) DESC, am.price_per_unit ASC NULLS LAST, am.presentation_name ASC
            LIMIT %s OFFSET %s
            """,
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {
            "clinical_drug_id": cid,
            "redirected_from_merged_id": redirected_from,
            "items": rows[:limit],
            "limit": limit,
            "offset": offset,
            "has_more": len(rows) > limit,
        }

    def get_medicine_substitutes(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        identifier: str,
        policy: str = "strict_clinical_drug",
        only_in_stock: bool = False,
        limit: int = 25,
        offset: int = 0,
    ) -> dict[str, Any]:
        """Rank exact generic equivalents and pack variants by formulary stock and unit cost savings."""
        idx_row = self.get_medicine_detail(
            tenant_id=tenant_id,
            user_subject=user_subject,
            identifier=identifier,
        )
        if idx_row is None:
            raise NotFoundError(f"Medicine presentation '{identifier}' not found.")

        pid = str(idx_row["presentation_id"])
        cand_bundle = self.get_candidates_by_policy(
            tenant_id=tenant_id,
            user_subject=user_subject,
            identifier=pid,
            policy=policy,
            limit=limit,
            offset=offset,
        )
        pack_rows = self.get_pack_variants(
            tenant_id=tenant_id,
            user_subject=user_subject,
            presentation_id=pid,
            limit=limit,
            offset=offset,
        )

        ref_ppu = idx_row.get("price_per_unit")
        if ref_ppu is None and idx_row.get("hospital_mrp") and idx_row.get("pack_quantity"):
            ref_ppu = Decimal(str(idx_row["hospital_mrp"])) / Decimal(str(idx_row["pack_quantity"]))

        def _enrich_savings(row: dict[str, Any]) -> dict[str, Any]:
            item = dict(row)
            cand_ppu = item.get("price_per_unit")
            if ref_ppu is not None and cand_ppu is not None:
                d_ref = Decimal(str(ref_ppu))
                d_cand = Decimal(str(cand_ppu))
                delta = d_cand - d_ref
                item["unit_price_delta"] = str(delta.quantize(Decimal("0.0001")))
                if d_ref > 0:
                    pct = ((d_ref - d_cand) / d_ref) * Decimal("100")
                    item["unit_savings_pct"] = str(pct.quantize(Decimal("0.01")))
            else:
                item["unit_price_delta"] = None
                item["unit_savings_pct"] = None
            return item

        exacts = [_enrich_savings(r) for r in (cand_bundle.get("items") or [])]
        if only_in_stock:
            exacts = [
                r for r in exacts
                if (r.get("hospital_availability_status") or r.get("availability_status") or "").lower() == "in_stock"
                or (r.get("hospital_stock_qty") is not None and Decimal(str(r["hospital_stock_qty"])) > 0)
            ]
        exacts.sort(
            key=lambda r: (
                0 if r.get("in_hospital_formulary") else 1,
                0 if (r.get("hospital_stock_qty") is not None and Decimal(str(r["hospital_stock_qty"])) > 0) else 1,
                float(r.get("price_per_unit")) if r.get("price_per_unit") is not None else 1e12,
                str(r.get("presentation_name") or ""),
            )
        )
        return {
            "index_medicine": {
                "presentation_id": pid,
                "clinical_drug_id": idx_row.get("clinical_drug_id"),
                "presentation_name": idx_row.get("presentation_name"),
                "canonical_name": idx_row.get("canonical_name"),
                "reference_price_per_unit": ref_ppu,
                "in_hospital_formulary": idx_row.get("hospital_formulary_id") is not None,
                "hospital_availability_status": idx_row.get("hospital_availability_status"),
            },
            "redirected_from_merged_id": idx_row.get("redirected_from_merged_id"),
            "policy_applied": policy,
            "same_clinical_composition": exacts,
            "pack_variants": pack_rows,
            "strength_alternatives": cand_bundle.get("alternatives") or [],
            "form_variants": cand_bundle.get("form_variants") or [],
            "limit": limit,
            "offset": offset,
            "has_more": bool(cand_bundle.get("has_more")),
        }

    def get_ingredient_detail(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        identifier: str,
    ) -> dict[str, Any]:
        """Resolve an active ingredient by UUID, SNOMED SCTID, slug, or name with chemical & safety metadata."""
        as_uuid = parse_uuid_or_none(identifier)
        target_id: str | None = None
        if as_uuid is not None:
            rows = self._q(
                f"SELECT ingredient_id::text AS id FROM {self.g}.ingredients WHERE ingredient_id = %s::uuid LIMIT 1",
                (as_uuid,),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )
            if rows:
                target_id = rows[0]["id"]
        else:
            sctid = _parse_sctid_int(identifier)
            if sctid is not None:
                rows = self._q(
                    f"SELECT ingredient_id::text AS id FROM {self.g}.ingredients WHERE snomed_sctid = %s LIMIT 1",
                    (sctid,),
                    tenant_id=tenant_id,
                    user_subject=user_subject,
                )
                if rows:
                    target_id = rows[0]["id"]
            if target_id is None:
                rows = self._q(
                    f"SELECT ingredient_id::text AS id FROM {self.g}.ingredients "
                    f"WHERE status IN ('active', 'merged') "
                    f"AND (LOWER(ingredient_slug) = LOWER(%s) OR LOWER(ingredient_name) = LOWER(%s)) "
                    f"ORDER BY (status = 'active') DESC LIMIT 1",
                    (identifier, identifier),
                    tenant_id=tenant_id,
                    user_subject=user_subject,
                )
                if rows:
                    target_id = rows[0]["id"]
        if target_id is None:
            raise NotFoundError(f"Ingredient '{identifier}' not found.")

        iid, redirected_from = self._follow_merge_chain(
            tenant_id=tenant_id,
            user_subject=user_subject,
            table="ingredients",
            id_col="ingredient_id",
            target_id=target_id,
        )
        rows = self._q(
            f"""
            SELECT
                i.ingredient_id::text AS ingredient_id,
                i.snomed_sctid::TEXT AS snomed_sctid,
                i.ingredient_name,
                i.ingredient_slug,
                i.snomed_edition,
                i.snomed_release_version,
                i.snomed_effective_time,
                i.snomed_is_active,
                i.cas_number,
                i.unii,
                i.molecular_formula,
                i.molecular_weight,
                i.smiles,
                i.inchi,
                i.iupac_name,
                i.description,
                i.toxicity,
                i.status,
                s.source_code,
                (
                    SELECT COUNT(DISTINCT cdi.clinical_drug_id)
                    FROM {self.g}.clinical_drug_ingredients cdi
                    WHERE cdi.ingredient_id = i.ingredient_id
                ) AS clinical_drug_count
            FROM {self.g}.ingredients i
            JOIN {self.g}.sources s ON s.source_id = i.source_id
            WHERE i.ingredient_id = %s::uuid
            LIMIT 1
            """,
            (iid,),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        if not rows:
            raise NotFoundError(f"Ingredient '{identifier}' not found.")
        detail = dict(rows[0])
        if redirected_from:
            detail["redirected_from_merged_id"] = redirected_from
        detail["aliases"] = self._q(
            f"SELECT ea.alias_text, ea.alias_kind, ea.language_code, s.source_code "
            f"FROM {self.g}.entity_aliases ea JOIN {self.g}.sources s ON s.source_id = ea.source_id "
            f"WHERE ea.ingredient_id = %s::uuid ORDER BY ea.alias_text ASC",
            (iid,),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        detail["safety_advice"] = self.get_ingredient_safety_advice(
            tenant_id=tenant_id,
            user_subject=user_subject,
            identifier=iid,
            limit=50,
            offset=0,
        )["items"]
        return detail

    def get_ingredient_safety_advice(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        identifier: str,
        limit: int = 50,
        offset: int = 0,
    ) -> dict[str, Any]:
        """Return source-explicit ingredient-level safety advice."""
        as_uuid = parse_uuid_or_none(identifier)
        if as_uuid is None:
            ing_rows = self._q(
                f"SELECT ingredient_id::text AS id FROM {self.g}.ingredients "
                f"WHERE status IN ('active', 'merged') "
                f"AND (LOWER(ingredient_slug) = LOWER(%s) OR LOWER(ingredient_name) = LOWER(%s)) "
                f"ORDER BY (status = 'active') DESC LIMIT 1",
                (identifier, identifier),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )
            if not ing_rows:
                raise NotFoundError(f"Ingredient '{identifier}' not found.")
            as_uuid = ing_rows[0]["id"]
        iid, redirected_from = self._follow_merge_chain(
            tenant_id=tenant_id,
            user_subject=user_subject,
            table="ingredients",
            id_col="ingredient_id",
            target_id=as_uuid,
        )
        rows = self._q(
            f"""
            SELECT
                isa.safety_id::text AS safety_id,
                isa.ingredient_id::text AS ingredient_id,
                isa.safety_type,
                isa.status,
                isa.description,
                s.source_code
            FROM {self.g}.ingredient_safety_advice isa
            JOIN {self.g}.sources s ON s.source_id = isa.source_id
            WHERE isa.ingredient_id = %s::uuid
            ORDER BY isa.safety_type ASC, s.trust_priority ASC
            LIMIT %s OFFSET %s
            """,
            (iid, limit + 1, offset),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {
            "ingredient_id": iid,
            "redirected_from_merged_id": redirected_from,
            "items": rows[:limit],
            "limit": limit,
            "offset": offset,
            "has_more": len(rows) > limit,
        }

    def list_dose_forms(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        q: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict[str, Any]:
        filters: list[str] = []
        params: list[Any] = []
        if q:
            pat = f"%{escape_like(q)}%"
            filters.append("(df.name ILIKE %s ESCAPE '\\' OR df.snomed_sctid::TEXT = %s)")
            params.extend([pat, q.strip()])
        where_sql = f"WHERE {' AND '.join(filters)}" if filters else ""
        params.extend([limit + 1, offset])
        rows = self._q(
            f"""
            SELECT
                df.dose_form_id::text AS dose_form_id,
                df.snomed_sctid::TEXT AS snomed_sctid,
                df.name,
                df.snomed_edition,
                df.snomed_release_version,
                df.snomed_effective_time,
                df.snomed_is_active,
                COUNT(DISTINCT cd.clinical_drug_id) AS clinical_drug_count
            FROM {self.g}.dose_forms df
            LEFT JOIN {self.g}.clinical_drugs cd
              ON cd.dose_form_id = df.dose_form_id AND cd.status = 'active'
            {where_sql}
            GROUP BY df.dose_form_id
            ORDER BY clinical_drug_count DESC, df.name ASC
            LIMIT %s OFFSET %s
            """,
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {"items": rows[:limit], "limit": limit, "offset": offset, "has_more": len(rows) > limit}

    def list_routes(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        q: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict[str, Any]:
        filters: list[str] = []
        params: list[Any] = []
        if q:
            pat = f"%{escape_like(q)}%"
            filters.append("(r.name ILIKE %s ESCAPE '\\' OR r.snomed_sctid::TEXT = %s)")
            params.extend([pat, q.strip()])
        where_sql = f"WHERE {' AND '.join(filters)}" if filters else ""
        params.extend([limit + 1, offset])
        rows = self._q(
            f"""
            SELECT
                r.route_id::text AS route_id,
                r.snomed_sctid::TEXT AS snomed_sctid,
                r.name,
                r.snomed_edition,
                r.snomed_release_version,
                r.snomed_effective_time,
                r.snomed_is_active,
                COUNT(DISTINCT cdr.clinical_drug_id) AS clinical_drug_count
            FROM {self.g}.routes_of_administration r
            LEFT JOIN {self.g}.clinical_drug_routes cdr ON cdr.route_id = r.route_id
            {where_sql}
            GROUP BY r.route_id
            ORDER BY clinical_drug_count DESC, r.name ASC
            LIMIT %s OFFSET %s
            """,
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {"items": rows[:limit], "limit": limit, "offset": offset, "has_more": len(rows) > limit}

    def list_brand_families(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        q: str | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> dict[str, Any]:
        filters: list[str] = []
        params: list[Any] = []
        if q:
            pat = f"%{escape_like(q)}%"
            filters.append("(bf.family_name ILIKE %s ESCAPE '\\' OR bf.abdm_product_sctid::TEXT = %s)")
            params.extend([pat, q.strip()])
        where_sql = f"WHERE {' AND '.join(filters)}" if filters else ""
        params.extend([limit + 1, offset])
        rows = self._q(
            f"""
            SELECT
                bf.brand_family_id::text AS brand_family_id,
                bf.abdm_product_sctid::TEXT AS abdm_product_sctid,
                bf.family_name,
                COUNT(DISTINCT bd.branded_drug_id) AS branded_drug_count
            FROM {self.g}.brand_families bf
            LEFT JOIN {self.g}.branded_drugs bd
              ON bd.brand_family_id = bf.brand_family_id AND bd.status = 'active'
            {where_sql}
            GROUP BY bf.brand_family_id
            ORDER BY branded_drug_count DESC, bf.family_name ASC
            LIMIT %s OFFSET %s
            """,
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {"items": rows[:limit], "limit": limit, "offset": offset, "has_more": len(rows) > limit}

    def get_brand_family_medicines(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        identifier: str,
        limit: int = 25,
        offset: int = 0,
    ) -> dict[str, Any]:
        as_uuid = parse_uuid_or_none(identifier)
        if as_uuid is not None:
            bf_rows = self._q(
                f"SELECT brand_family_id::text, abdm_product_sctid::TEXT, family_name "
                f"FROM {self.g}.brand_families WHERE brand_family_id = %s::uuid LIMIT 1",
                (as_uuid,),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )
        else:
            sctid = _parse_sctid_int(identifier)
            if sctid is not None:
                bf_rows = self._q(
                    f"SELECT brand_family_id::text, abdm_product_sctid::TEXT, family_name "
                    f"FROM {self.g}.brand_families WHERE abdm_product_sctid = %s LIMIT 1",
                    (sctid,),
                    tenant_id=tenant_id,
                    user_subject=user_subject,
                )
            else:
                bf_rows = self._q(
                    f"SELECT brand_family_id::text, abdm_product_sctid::TEXT, family_name "
                    f"FROM {self.g}.brand_families WHERE LOWER(family_name) = LOWER(%s) LIMIT 1",
                    (identifier,),
                    tenant_id=tenant_id,
                    user_subject=user_subject,
                )
        if not bf_rows:
            raise NotFoundError(f"Brand family '{identifier}' not found.")
        bf = bf_rows[0]
        rows = self._q(
            f"""
            SELECT
                am.presentation_id, am.presentation_name, am.clinical_drug_id,
                am.abdm_generic_sctid, am.canonical_name, am.salt_composition_display,
                am.dosage_form, am.branded_drug_id, am.brand_drug_name,
                am.source_code, am.mrp, am.price_per_unit, am.availability_status,
                am.hospital_formulary_id, am.hospital_stock_qty
            FROM {self.g}.api_medicines am
            JOIN {self.g}.branded_drugs bd ON bd.branded_drug_id = am.branded_drug_id
            WHERE bd.brand_family_id = %s::uuid
            ORDER BY am.presentation_name ASC
            LIMIT %s OFFSET %s
            """,
            (bf["brand_family_id"], limit + 1, offset),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {
            "brand_family": bf,
            "clinical_warning": "Products under the same brand family may differ in strengths, dosage forms, or active ingredients.",
            "items": rows[:limit],
            "limit": limit,
            "offset": offset,
            "has_more": len(rows) > limit,
        }

    def lookup_snomed_concept(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        sctid: str,
    ) -> dict[str, Any]:
        """Resolve an ABDM/SNOMED numeric SCTID across all canonical entity and reference tables."""
        concept_int = _parse_sctid_int(sctid)
        if concept_int is None:
            raise ValidationError("SNOMED SCTID must be a positive 1-to-19 digit integer.")
        matches: list[dict[str, Any]] = []
        queries = (
            (
                "ingredient",
                f"SELECT ingredient_id::text AS entity_id, snomed_sctid::TEXT AS sctid, ingredient_name AS name, "
                f"snomed_edition, snomed_release_version, snomed_effective_time, snomed_is_active, status "
                f"FROM {self.g}.ingredients WHERE snomed_sctid = %s",
            ),
            (
                "clinical_drug",
                f"SELECT clinical_drug_id::text AS entity_id, abdm_generic_sctid::TEXT AS sctid, canonical_name AS name, "
                f"snomed_edition, snomed_release_version, snomed_effective_time, snomed_is_active, status "
                f"FROM {self.g}.clinical_drugs WHERE abdm_generic_sctid = %s",
            ),
            (
                "branded_drug",
                f"SELECT branded_drug_id::text AS entity_id, abdm_brand_sctid::TEXT AS sctid, brand_drug_name AS name, "
                f"NULL::text AS snomed_edition, NULL::text AS snomed_release_version, NULL::date AS snomed_effective_time, "
                f"TRUE AS snomed_is_active, status FROM {self.g}.branded_drugs WHERE abdm_brand_sctid = %s",
            ),
            (
                "brand_family",
                f"SELECT brand_family_id::text AS entity_id, abdm_product_sctid::TEXT AS sctid, family_name AS name, "
                f"NULL::text AS snomed_edition, NULL::text AS snomed_release_version, NULL::date AS snomed_effective_time, "
                f"TRUE AS snomed_is_active, 'active'::text AS status FROM {self.g}.brand_families WHERE abdm_product_sctid = %s",
            ),
            (
                "dose_form",
                f"SELECT dose_form_id::text AS entity_id, snomed_sctid::TEXT AS sctid, name, "
                f"snomed_edition, snomed_release_version, snomed_effective_time, snomed_is_active, 'active'::text AS status "
                f"FROM {self.g}.dose_forms WHERE snomed_sctid = %s",
            ),
            (
                "route_of_administration",
                f"SELECT route_id::text AS entity_id, snomed_sctid::TEXT AS sctid, name, "
                f"snomed_edition, snomed_release_version, snomed_effective_time, snomed_is_active, 'active'::text AS status "
                f"FROM {self.g}.routes_of_administration WHERE snomed_sctid = %s",
            ),
            (
                "party",
                f"SELECT party_id::text AS entity_id, abdm_supplier_sctid::TEXT AS sctid, party_name AS name, "
                f"NULL::text AS snomed_edition, NULL::text AS snomed_release_version, NULL::date AS snomed_effective_time, "
                f"TRUE AS snomed_is_active, 'active'::text AS status FROM {self.g}.parties WHERE abdm_supplier_sctid = %s",
            ),
        )
        for etype, sql_stmt in queries:
            for r in self._q(sql_stmt, (concept_int,), tenant_id=tenant_id, user_subject=user_subject):
                matches.append({"entity_type": etype, **r})
        return {"sctid": str(concept_int), "found": bool(matches), "matches": matches}

    def list_crosswalks(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        verification_status: str | None = None,
        entity_type: str | None = None,
        source_code: str | None = None,
        max_confidence: Decimal | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> dict[str, Any]:
        """Query current canonical_crosswalk mappings for terminology review or QA dashboards."""
        filters = ["cc.mapping_validity_status = 'current'"]
        params: list[Any] = []
        if verification_status:
            filters.append("cc.verification_status = %s")
            params.append(verification_status)
        if entity_type:
            filters.append("cc.entity_type = %s")
            params.append(entity_type)
        if source_code:
            filters.append("LOWER(s.source_code) = LOWER(%s)")
            params.append(source_code)
        if max_confidence is not None:
            filters.append("cc.confidence_score <= %s")
            params.append(max_confidence)
        params.extend([limit + 1, offset])
        rows = self._q(
            f"""
            SELECT
                cc.crosswalk_id::text AS crosswalk_id,
                s.source_code,
                cc.entity_type,
                cc.ingredient_id::text AS ingredient_id,
                cc.clinical_drug_id::text AS clinical_drug_id,
                cc.branded_drug_id::text AS branded_drug_id,
                cc.presentation_id::text AS presentation_id,
                cc.match_method,
                cc.confidence_score,
                cc.verification_status,
                cc.reviewed_by,
                cc.reviewed_at,
                smr.external_record_id,
                smr.record_status,
                cc.updated_at
            FROM {self.g}.canonical_crosswalk cc
            JOIN {self.g}.sources s ON s.source_id = cc.source_id
            LEFT JOIN {self.g}.source_medicine_records smr ON smr.source_record_uuid = cc.source_record_uuid
            WHERE {' AND '.join(filters)}
            ORDER BY (cc.verification_status = 'pending_review') DESC, cc.confidence_score ASC, cc.updated_at DESC
            LIMIT %s OFFSET %s
            """,
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {"items": rows[:limit], "limit": limit, "offset": offset, "has_more": len(rows) > limit}

    def get_hospital_formulary_detail(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        formulary_id: str,
    ) -> dict[str, Any]:
        rows = self._q(
            f"""
            SELECT
                hf.formulary_id::text AS formulary_id, hf.tenant_id::text AS tenant_id,
                hf.local_drug_code, hf.local_name,
                hf.clinical_drug_id::text AS clinical_drug_id, cd.canonical_name, cd.abdm_generic_sctid::TEXT AS abdm_generic_sctid,
                hf.branded_drug_id::text AS branded_drug_id, bd.brand_drug_name,
                hf.presentation_id::text AS presentation_id, p.presentation_name, p.gtin_ean,
                hf.formulary_status, hf.is_active,
                hps.mrp, hps.procurement_cost, hps.stock_qty, hps.availability_status,
                hps.updated_at AS stock_updated_at
            FROM {self.g}.hospital_formulary hf
            LEFT JOIN {self.g}.hospital_pricing_stock hps
              ON hps.tenant_id = hf.tenant_id AND hps.formulary_id = hf.formulary_id
            LEFT JOIN {self.g}.clinical_drugs cd ON cd.clinical_drug_id = hf.clinical_drug_id
            LEFT JOIN {self.g}.branded_drugs bd ON bd.branded_drug_id = hf.branded_drug_id
            LEFT JOIN {self.g}.presentations p ON p.presentation_id = hf.presentation_id
            WHERE hf.tenant_id = {self.g}.fn_current_tenant_id()
              AND (hf.formulary_id = {self.g}.fn_try_uuid(%s) OR hf.local_drug_code = %s)
            LIMIT 1
            """,
            (formulary_id, formulary_id),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        if not rows:
            raise NotFoundError(f"Hospital formulary item '{formulary_id}' not found.")
        item = dict(rows[0])
        item["aliases"] = self._q(
            f"SELECT alias_id::text AS alias_id, alias_text, alias_kind "
            f"FROM {self.g}.hospital_aliases "
            f"WHERE tenant_id = {self.g}.fn_current_tenant_id() AND formulary_id = %s::uuid ORDER BY alias_text ASC",
            (item["formulary_id"],),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        if item.get("clinical_drug_id"):
            item["stocked_equivalents"] = self._q(
                f"""
                SELECT
                    hf2.formulary_id::text AS formulary_id, hf2.local_drug_code, hf2.local_name,
                    hf2.presentation_id::text AS presentation_id,
                    hps2.mrp, hps2.stock_qty, hps2.availability_status
                FROM {self.g}.hospital_formulary hf2
                JOIN {self.g}.hospital_pricing_stock hps2
                  ON hps2.tenant_id = hf2.tenant_id AND hps2.formulary_id = hf2.formulary_id
                WHERE hf2.tenant_id = {self.g}.fn_current_tenant_id()
                  AND hf2.is_active = TRUE
                  AND hf2.clinical_drug_id = %s::uuid
                  AND hf2.formulary_id <> %s::uuid
                  AND hps2.availability_status = 'in_stock'
                  AND hps2.stock_qty > 0
                ORDER BY hps2.mrp ASC NULLS LAST
                LIMIT 10
                """,
                (item["clinical_drug_id"], item["formulary_id"]),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )
        else:
            item["stocked_equivalents"] = []
        return item

    def list_hospital_stock_alerts(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        statuses: Sequence[str] | None = None,
        max_stock_qty: Decimal | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> dict[str, Any]:
        """List low-stock, out-of-stock, and discontinued hospital formulary items with alternative counts."""
        target_statuses = list(statuses) if statuses else ["low_stock", "out_of_stock", "discontinued"]
        filters = [
            f"hf.tenant_id = {self.g}.fn_current_tenant_id()",
            "hf.is_active = TRUE",
        ]
        params: list[Any] = []
        if max_stock_qty is not None:
            filters.append("(COALESCE(hps.availability_status, 'out_of_stock') = ANY(%s::text[]) OR COALESCE(hps.stock_qty, 0) <= %s)")
            params.extend([target_statuses, max_stock_qty])
        else:
            filters.append("COALESCE(hps.availability_status, 'out_of_stock') = ANY(%s::text[])")
            params.append(target_statuses)
        params.extend([limit + 1, offset])
        rows = self._q(
            f"""
            SELECT
                hf.formulary_id::text AS formulary_id,
                hf.local_drug_code,
                hf.local_name,
                hf.formulary_status,
                hf.clinical_drug_id::text AS clinical_drug_id,
                cd.canonical_name,
                hf.presentation_id::text AS presentation_id,
                hps.mrp,
                hps.procurement_cost,
                hps.stock_qty,
                COALESCE(hps.availability_status, 'out_of_stock') AS availability_status,
                hps.updated_at AS stock_updated_at,
                (
                    SELECT COUNT(*)
                    FROM {self.g}.hospital_formulary hf_alt
                    JOIN {self.g}.hospital_pricing_stock hps_alt
                      ON hps_alt.tenant_id = hf_alt.tenant_id AND hps_alt.formulary_id = hf_alt.formulary_id
                    WHERE hf_alt.tenant_id = hf.tenant_id
                      AND hf_alt.is_active = TRUE
                      AND hf_alt.formulary_id <> hf.formulary_id
                      AND hf.clinical_drug_id IS NOT NULL
                      AND hf_alt.clinical_drug_id = hf.clinical_drug_id
                      AND hps_alt.availability_status = 'in_stock'
                      AND hps_alt.stock_qty > 0
                ) AS equivalent_in_stock_count
            FROM {self.g}.hospital_formulary hf
            LEFT JOIN {self.g}.hospital_pricing_stock hps
              ON hps.tenant_id = hf.tenant_id AND hps.formulary_id = hf.formulary_id
            LEFT JOIN {self.g}.clinical_drugs cd ON cd.clinical_drug_id = hf.clinical_drug_id
            WHERE {' AND '.join(filters)}
            ORDER BY COALESCE(hps.stock_qty, 0) ASC, hf.local_name ASC
            LIMIT %s OFFSET %s
            """,
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {"items": rows[:limit], "limit": limit, "offset": offset, "has_more": len(rows) > limit}

    def list_hospital_aliases(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        q: str | None = None,
        formulary_id: str | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> dict[str, Any]:
        filters = [f"ha.tenant_id = {self.g}.fn_current_tenant_id()"]
        params: list[Any] = []
        if q:
            pat = f"%{escape_like(q)}%"
            filters.append("(ha.alias_text ILIKE %s ESCAPE '\\' OR similarity(LOWER(ha.alias_text), %s) >= 0.25)")
            params.extend([pat, q.lower()])
        if formulary_id:
            filters.append("ha.formulary_id = %s::uuid")
            params.append(formulary_id)
        params.extend([limit + 1, offset])
        rows = self._q(
            f"""
            SELECT
                ha.alias_id::text AS alias_id,
                ha.alias_text,
                ha.alias_kind,
                ha.formulary_id::text AS formulary_id,
                hf.local_drug_code,
                hf.local_name,
                ha.ingredient_id::text AS ingredient_id,
                ha.clinical_drug_id::text AS clinical_drug_id,
                ha.branded_drug_id::text AS branded_drug_id,
                ha.presentation_id::text AS presentation_id
            FROM {self.g}.hospital_aliases ha
            LEFT JOIN {self.g}.hospital_formulary hf
              ON hf.tenant_id = ha.tenant_id AND hf.formulary_id = ha.formulary_id
            WHERE {' AND '.join(filters)}
            ORDER BY ha.alias_text ASC, ha.alias_id ASC
            LIMIT %s OFFSET %s
            """,
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {"items": rows[:limit], "limit": limit, "offset": offset, "has_more": len(rows) > limit}

    def list_sources(
        self,
        *,
        tenant_id: str,
        user_subject: str,
    ) -> list[dict[str, Any]]:
        """List active sources and license/entitlement visibility for the current tenant."""
        return self._q(
            f"""
            SELECT
                s.source_id::text AS source_id,
                s.source_code,
                s.source_name,
                s.source_type,
                s.visibility_scope,
                s.trust_priority,
                s.is_active,
                sp.commercial_display_allowed,
                sp.clinical_display_allowed,
                sp.license_expires_at,
                sp.redistribution_allowed,
                tse.is_allowed AS tenant_allowed,
                tse.allowed_classifications,
                tse.expires_at AS entitlement_expires_at
            FROM {self.g}.sources s
            LEFT JOIN {self.g}.source_policies sp ON sp.source_id = s.source_id
            LEFT JOIN {self.g}.tenant_source_entitlements tse
              ON tse.source_id = s.source_id AND tse.tenant_id = {self.g}.fn_current_tenant_id()
            ORDER BY s.trust_priority ASC, s.source_code ASC
            """,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )

    def get_hospital_settings(
        self,
        *,
        tenant_id: str,
        user_subject: str,
    ) -> dict[str, Any]:
        t_rows = self._q(
            f"""
            SELECT
                t.tenant_id::text AS tenant_id,
                t.tenant_code,
                t.tenant_name,
                t.tenant_type,
                t.status,
                ts.default_currency,
                ts.candidate_matching_policy,
                ts.show_unverified_crosswalks,
                ts.api_freshness_ttl_hours,
                ts.updated_at AS settings_updated_at
            FROM {self.g}.tenants t
            LEFT JOIN {self.g}.tenant_settings ts ON ts.tenant_id = t.tenant_id
            WHERE t.tenant_id = {self.g}.fn_current_tenant_id()
            LIMIT 1
            """,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        if not t_rows:
            raise NotFoundError("Tenant settings not found.")
        return {
            "tenant": t_rows[0],
            "entitled_sources": self.list_sources(tenant_id=tenant_id, user_subject=user_subject),
        }

    def list_audit_events(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        event_category: str | None = None,
        entity_type: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict[str, Any]:
        filters: list[str] = []
        params: list[Any] = []
        if event_category:
            filters.append("ae.event_category = %s")
            params.append(event_category)
        if entity_type:
            filters.append("ae.entity_type = %s")
            params.append(entity_type)
        where_sql = f"WHERE {' AND '.join(filters)}" if filters else ""
        params.extend([limit + 1, offset])
        rows = self._q(
            f"""
            SELECT
                ae.audit_id, ae.event_category, ae.tenant_id::text AS tenant_id,
                ae.source_id::text AS source_id, ae.batch_id::text AS batch_id,
                ae.actor_id, ae.entity_type, ae.entity_id::text AS entity_id,
                ae.action, ae.old_state, ae.new_state, ae.occurred_at
            FROM {self.g}.audit_events ae
            {where_sql}
            ORDER BY ae.occurred_at DESC, ae.audit_id DESC
            LIMIT %s OFFSET %s
            """,
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {"items": rows[:limit], "limit": limit, "offset": offset, "has_more": len(rows) > limit}

    def list_medicine_audit_log(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        entity_table: str | None = None,
        entity_uuid: str | None = None,
        operation: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict[str, Any]:
        filters: list[str] = []
        params: list[Any] = []
        if entity_table:
            filters.append("mal.entity_table = %s")
            params.append(entity_table)
        if entity_uuid:
            filters.append("mal.entity_uuid = %s::uuid")
            params.append(entity_uuid)
        if operation:
            filters.append("mal.operation = %s")
            params.append(operation)
        where_sql = f"WHERE {' AND '.join(filters)}" if filters else ""
        params.extend([limit + 1, offset])
        rows = self._q(
            f"""
            SELECT
                mal.history_id, mal.entity_table, mal.entity_uuid::text AS entity_uuid,
                mal.tenant_id::text AS tenant_id, mal.source_id::text AS source_id,
                mal.batch_id::text AS batch_id, mal.operation, mal.valid_from, mal.valid_to,
                mal.old_row_data, mal.new_row_data, mal.changed_by, mal.changed_at
            FROM {self.g}.medicine_audit_log mal
            {where_sql}
            ORDER BY mal.changed_at DESC, mal.history_id DESC
            LIMIT %s OFFSET %s
            """,
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {"items": rows[:limit], "limit": limit, "offset": offset, "has_more": len(rows) > limit}

    def list_crosswalk_history(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        crosswalk_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict[str, Any]:
        filters: list[str] = []
        params: list[Any] = []
        if crosswalk_id:
            filters.append("ch.crosswalk_id = %s::uuid")
            params.append(crosswalk_id)
        where_sql = f"WHERE {' AND '.join(filters)}" if filters else ""
        params.extend([limit + 1, offset])
        rows = self._q(
            f"""
            SELECT
                ch.history_id, ch.crosswalk_id::text AS crosswalk_id,
                ch.tenant_id::text AS tenant_id, ch.source_id::text AS source_id,
                ch.batch_id::text AS batch_id, ch.old_canonical_id::text AS old_canonical_id,
                ch.new_canonical_id::text AS new_canonical_id, ch.match_method,
                ch.changed_by, ch.reason, ch.changed_at
            FROM {self.g}.crosswalk_history ch
            {where_sql}
            ORDER BY ch.changed_at DESC, ch.history_id DESC
            LIMIT %s OFFSET %s
            """,
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {"items": rows[:limit], "limit": limit, "offset": offset, "has_more": len(rows) > limit}
