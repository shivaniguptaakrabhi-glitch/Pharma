"""Medicine detail, batch lookup, source/child rows, and candidate policy resolution."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Any, Literal, Sequence

from pharma_core.errors import NotFoundError
from pharma_core.normalization import (
    escape_like,
    mass_unit_factor_to_mg,
    normalize_strength_unit,
    parse_search_query,
    parse_uuid_or_none,
)

ChildKind = Literal[
    "ingredients",
    "uses",
    "warnings",
    "side_effects",
    "drug_interactions",
    "food_interactions",
    "safety",
]


class MedicineQueriesMixin:
    """Medicine presentation detail and relationship candidate queries."""

    def get_medicine_detail(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        identifier: str,
    ) -> dict[str, Any] | None:
        as_uuid = parse_uuid_or_none(identifier)
        if as_uuid is not None:
            active_pid, redirected_from = self._follow_merge_chain(
                tenant_id=tenant_id,
                user_subject=user_subject,
                table="presentations",
                id_col="presentation_id",
                target_id=as_uuid,
            )
            rows = self._q(
                f"SELECT * FROM {self.g}.api_medicines WHERE presentation_id = %s::uuid LIMIT 1",
                (active_pid,),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )
            if rows:
                detail = self._enrich_hospital_formulary_fallback(
                    tenant_id=tenant_id, user_subject=user_subject, row=rows[0]
                )
                if redirected_from:
                    detail["redirected_from_merged_id"] = redirected_from
                return detail

        rows = self._q(
            f"SELECT * FROM {self.g}.api_medicines WHERE legacy_medicine_id = %s OR gtin_ean = %s LIMIT 1",
            (identifier, identifier),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        if rows:
            return self._enrich_hospital_formulary_fallback(
                tenant_id=tenant_id, user_subject=user_subject, row=rows[0]
            )

        # Follow merged_into_id if a legacy_medicine_id or gtin_ean points to a merged presentation
        try:
            active_pid, _, redirected_from = self._resolve_presentation_keys_with_redirect(
                tenant_id=tenant_id, user_subject=user_subject, identifier=identifier
            )
        except NotFoundError:
            return None
        rows = self._q(
            f"SELECT * FROM {self.g}.api_medicines WHERE presentation_id = %s::uuid LIMIT 1",
            (active_pid,),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        if not rows:
            return None
        detail = self._enrich_hospital_formulary_fallback(
            tenant_id=tenant_id, user_subject=user_subject, row=rows[0]
        )
        if redirected_from:
            detail["redirected_from_merged_id"] = redirected_from
        return detail

    def batch_get_medicines(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        presentation_ids: list[str],
        legacy_medicine_ids: list[str],
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if presentation_ids:
            clauses.append("presentation_id = ANY(%s::uuid[])")
            params.append(presentation_ids)
        if legacy_medicine_ids:
            clauses.append("legacy_medicine_id = ANY(%s::text[])")
            params.append(legacy_medicine_ids)
        if not clauses:
            return []
        return self._q(
            f"SELECT * FROM {self.g}.api_medicines WHERE {' OR '.join(clauses)}",
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )

    def _resolve_presentation_keys_with_redirect(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        identifier: str,
    ) -> tuple[str, str, str | None]:
        """Resolve presentation UUID, legacy_medicine_id, or gtin_ean while following merged_into_id."""
        as_uuid = parse_uuid_or_none(identifier)
        pid_found: str | None = None
        if as_uuid is not None:
            rows = self._q(
                f"SELECT presentation_id::text AS pid FROM {self.g}.presentations WHERE presentation_id = %s::uuid LIMIT 1",
                (as_uuid,),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )
            if rows:
                pid_found = rows[0]["pid"]
        if pid_found is None:
            rows = self._q(
                f"""
                SELECT p.presentation_id::text AS pid
                FROM {self.g}.source_offers so
                JOIN {self.g}.presentations p ON p.presentation_id = so.presentation_id
                WHERE so.legacy_medicine_id = %s
                LIMIT 1
                """,
                (identifier,),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )
            if rows:
                pid_found = rows[0]["pid"]
        if pid_found is None:
            rows = self._q(
                f"""
                SELECT presentation_id::text AS pid
                FROM {self.g}.presentations
                WHERE gtin_ean = %s AND status IN ('active', 'merged')
                ORDER BY (status = 'active') DESC
                LIMIT 1
                """,
                (identifier,),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )
            if rows:
                pid_found = rows[0]["pid"]
        if pid_found is None:
            raise NotFoundError(f"Presentation '{identifier}' not found.")

        active_pid, redirected_from = self._follow_merge_chain(
            tenant_id=tenant_id,
            user_subject=user_subject,
            table="presentations",
            id_col="presentation_id",
            target_id=pid_found,
        )
        cd_rows = self._q(
            f"SELECT clinical_drug_id::text AS cid FROM {self.g}.presentations WHERE presentation_id = %s::uuid LIMIT 1",
            (active_pid,),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        if not cd_rows:
            raise NotFoundError(f"Presentation '{identifier}' not found.")
        active_cid, _ = self._follow_merge_chain(
            tenant_id=tenant_id,
            user_subject=user_subject,
            table="clinical_drugs",
            id_col="clinical_drug_id",
            target_id=cd_rows[0]["cid"],
        )
        return active_pid, active_cid, redirected_from

    def _resolve_presentation_keys(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        identifier: str,
    ) -> tuple[str, str]:
        pid, cid, _ = self._resolve_presentation_keys_with_redirect(
            tenant_id=tenant_id,
            user_subject=user_subject,
            identifier=identifier,
        )
        return pid, cid

    def get_clinical_drug_routes(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        clinical_drug_id: str,
    ) -> list[dict[str, Any]]:
        """Return SNOMED-governed routes of administration for a clinical drug."""
        return self._q(
            f"""
            SELECT
                r.route_id::text AS route_id,
                r.snomed_sctid::TEXT AS snomed_sctid,
                r.name AS route_name,
                r.snomed_edition,
                r.snomed_release_version,
                r.snomed_effective_time,
                r.snomed_is_active
            FROM {self.g}.clinical_drug_routes cdr
            JOIN {self.g}.routes_of_administration r ON r.route_id = cdr.route_id
            WHERE cdr.clinical_drug_id = %s::uuid
            ORDER BY r.name ASC
            """,
            (clinical_drug_id,),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )

    def get_pack_variants(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        presentation_id: str,
        limit: int = 25,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        """Return sibling commercial pack sizes for the same branded drug and clinical drug."""
        cur = self._q(
            f"SELECT clinical_drug_id::text AS cid, branded_drug_id::text AS bid "
            f"FROM {self.g}.presentations WHERE presentation_id = %s::uuid LIMIT 1",
            (presentation_id,),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        if not cur or not cur[0].get("bid"):
            return []
        cid = cur[0]["cid"]
        bid = cur[0]["bid"]
        return self._q(
            f"""
            SELECT
                p.presentation_id::text AS presentation_id,
                p.presentation_name,
                p.pack_quantity,
                p.pack_unit,
                p.packaging_type,
                p.gtin_ean,
                (hf.formulary_id IS NOT NULL) AS in_hospital_formulary,
                hf.formulary_id::text AS hospital_formulary_id
            FROM {self.g}.presentations p
            LEFT JOIN {self.g}.hospital_formulary hf
              ON hf.tenant_id = {self.g}.fn_current_tenant_id()
             AND hf.presentation_id = p.presentation_id
             AND hf.is_active = TRUE
            WHERE p.status = 'active'
              AND p.clinical_drug_id = %s::uuid
              AND p.branded_drug_id = %s::uuid
              AND p.presentation_id <> %s::uuid
            ORDER BY p.pack_quantity ASC NULLS LAST, p.presentation_name ASC
            LIMIT %s OFFSET %s
            """,
            (cid, bid, presentation_id, limit, offset),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )

    def get_medicine_sources(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        identifier: str,
    ) -> dict[str, Any]:
        """Return full source offers, active crosswalk mappings, and hospital formulary links for a medicine."""
        pid, cid, redirected_from = self._resolve_presentation_keys_with_redirect(
            tenant_id=tenant_id,
            user_subject=user_subject,
            identifier=identifier,
        )
        offers = self._q(
            f"""
            SELECT
                so.offer_id::text AS offer_id,
                so.legacy_medicine_id,
                s.source_code,
                s.source_name,
                s.source_type,
                s.visibility_scope,
                s.trust_priority,
                so.data_classification,
                so.mrp,
                so.price_per_unit,
                so.price_currency,
                so.availability_status,
                so.fresh_until,
                so.last_verified_at,
                so.verification_status,
                so.source_url,
                so.batch_id::text AS batch_id,
                smr.external_record_id,
                smr.record_status,
                smr.source_updated_at,
                smr.retrieved_at
            FROM {self.g}.source_offers so
            JOIN {self.g}.sources s ON s.source_id = so.source_id
            LEFT JOIN {self.g}.source_medicine_records smr ON smr.source_record_uuid = so.source_record_uuid
            WHERE so.presentation_id = %s::uuid
              AND {self.g}.fn_can_access_source(so.source_id, so.data_classification)
            ORDER BY s.trust_priority ASC, so.last_verified_at DESC NULLS LAST
            """,
            (pid,),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        crosswalks = self._q(
            f"""
            SELECT
                cc.crosswalk_id::text AS crosswalk_id,
                s.source_code,
                s.source_name,
                cc.entity_type,
                cc.confidence_score,
                cc.verification_status,
                cc.mapping_validity_status,
                cc.match_method,
                cc.batch_id::text AS batch_id,
                smr.external_record_id,
                smr.entity_scope AS source_entity_scope,
                smr.record_status
            FROM {self.g}.canonical_crosswalk cc
            JOIN {self.g}.sources s ON s.source_id = cc.source_id
            LEFT JOIN {self.g}.source_medicine_records smr ON smr.source_record_uuid = cc.source_record_uuid
            WHERE cc.mapping_validity_status = 'current'
              AND (
                  cc.presentation_id = %s::uuid
                  OR cc.clinical_drug_id = %s::uuid
              )
              AND {self.g}.fn_can_access_source(cc.source_id, 'public_catalog')
            ORDER BY cc.confidence_score DESC, s.trust_priority ASC
            """,
            (pid, cid),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        hospital_links = self._q(
            f"""
            SELECT
                hf.formulary_id::text AS formulary_id,
                hf.local_drug_code,
                hf.local_name,
                hf.formulary_status,
                CASE
                    WHEN hf.presentation_id = %s::uuid THEN 'presentation'
                    ELSE 'clinical_drug'
                END AS mapping_level,
                hps.mrp,
                hps.procurement_cost,
                hps.stock_qty,
                hps.availability_status,
                hps.updated_at AS stock_updated_at
            FROM {self.g}.hospital_formulary hf
            LEFT JOIN {self.g}.hospital_pricing_stock hps
              ON hps.tenant_id = hf.tenant_id AND hps.formulary_id = hf.formulary_id
            WHERE hf.tenant_id = {self.g}.fn_current_tenant_id()
              AND hf.is_active = TRUE
              AND (hf.presentation_id = %s::uuid OR hf.clinical_drug_id = %s::uuid)
            ORDER BY (hf.presentation_id = %s::uuid) DESC, hf.local_name ASC
            """,
            (pid, pid, cid, pid),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {
            "presentation_id": pid,
            "clinical_drug_id": cid,
            "redirected_from_merged_id": redirected_from,
            "offers": offers,
            "crosswalks": crosswalks,
            "hospital_formulary_links": hospital_links,
        }

    def get_medicine_child_rows(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        child_kind: ChildKind,
        identifier: str,
        limit: int,
        offset: int,
        interaction_type: str | None = None,
    ) -> dict[str, Any]:
        pid, cid = self._resolve_presentation_keys(
            tenant_id=tenant_id,
            user_subject=user_subject,
            identifier=identifier,
        )
        if child_kind == "ingredients":
            sql_stmt = f"""
                SELECT
                    cdi.ingredient_id, i.snomed_sctid::TEXT AS snomed_sctid,
                    cdi.ingredient_order, cdi.ingredient_name, i.ingredient_slug,
                    cdi.strength_raw, cdi.strength_value, cdi.strength_unit,
                    cdi.strength_mg, cdi.normalized_value, cdi.normalized_unit,
                    cdi.denominator_value, cdi.denominator_unit
                FROM {self.g}.clinical_drug_ingredients cdi
                JOIN {self.g}.ingredients i ON i.ingredient_id = cdi.ingredient_id
                WHERE cdi.clinical_drug_id = %s::uuid
                ORDER BY cdi.ingredient_order ASC
                LIMIT %s OFFSET %s
            """
            params: list[Any] = [cid, limit + 1, offset]
        elif child_kind == "images":
            sql_stmt = f"""
                SELECT
                    pi.image_id, pi.image_url, pi.image_s3_key, pi.image_storage_url,
                    pi.is_primary, pi.image_order, s.source_code
                FROM {self.g}.presentation_images pi
                JOIN {self.g}.sources s ON s.source_id = pi.source_id
                WHERE pi.presentation_id = %s::uuid
                ORDER BY pi.is_primary DESC, pi.image_order ASC
                LIMIT %s OFFSET %s
            """
            params = [pid, limit + 1, offset]
        elif child_kind == "safety":
            extra = ""
            params = [cid]
            if interaction_type:
                extra = " AND LOWER(sa.interaction_type) = LOWER(%s)"
                params.append(interaction_type)
            params.extend([limit + 1, offset])
            sql_stmt = f"""
                SELECT
                    sa.safety_id, sa.interaction_type, sa.status, sa.description,
                    sa.content_hash, s.source_code, sa.batch_id
                FROM {self.g}.clinical_drug_safety_advice sa
                JOIN {self.g}.sources s ON s.source_id = sa.source_id
                WHERE sa.clinical_drug_id = %s::uuid
                  AND sa.is_current = TRUE{extra}
                ORDER BY sa.interaction_type ASC, s.trust_priority ASC
                LIMIT %s OFFSET %s
            """
        else:
            table_map = {
                "uses": ("clinical_drug_uses", "use_order ASC"),
                "warnings": ("clinical_drug_warnings", "warning_order ASC"),
                "side_effects": ("clinical_drug_side_effects", "side_effect_order ASC"),
                "drug_interactions": ("clinical_drug_interactions", "interaction_order ASC"),
                "food_interactions": ("clinical_drug_food_interactions", "factor ASC"),
            }
            tbl, order_by = table_map[child_kind]
            sql_stmt = f"""
                SELECT t.*, s.source_code
                FROM {self.g}.{tbl} t
                JOIN {self.g}.sources s ON s.source_id = t.source_id
                WHERE t.clinical_drug_id = %s::uuid
                ORDER BY {order_by}
                LIMIT %s OFFSET %s
            """
            params = [cid, limit + 1, offset]

        rows = self._q(sql_stmt, params, tenant_id=tenant_id, user_subject=user_subject)
        return {
            "presentation_id": pid,
            "clinical_drug_id": cid,
            "items": rows[:limit],
            "limit": limit,
            "offset": offset,
            "has_more": len(rows) > limit,
        }

    def get_candidates_by_policy(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        identifier: str,
        policy: str,
        limit: int,
        offset: int,
    ) -> dict[str, Any]:
        """Resolve tiered exact equivalents, strength alternatives, and form variants with formulary priority."""
        pid, cid, redirected_from = self._resolve_presentation_keys_with_redirect(
            tenant_id=tenant_id,
            user_subject=user_subject,
            identifier=identifier,
        )
        base_rows = self._q(
            f"""
            SELECT
                cd.clinical_drug_id::text AS clinical_drug_id,
                cd.abdm_generic_sctid::TEXT AS abdm_generic_sctid,
                cd.canonical_name,
                cd.dose_form_id::text AS dose_form_id,
                df.name AS dosage_form,
                cd.release_characteristic,
                cd.ingredient_count,
                cd.snomed_edition,
                cd.snomed_release_version,
                cd.snomed_effective_time,
                cd.snomed_is_active,
                COALESCE(ARRAY(
                    SELECT cdi.ingredient_id::text
                    FROM {self.g}.clinical_drug_ingredients cdi
                    WHERE cdi.clinical_drug_id = cd.clinical_drug_id
                    ORDER BY cdi.ingredient_id ASC
                ), ARRAY[]::text[]) AS ing_ids,
                COALESCE(ARRAY(
                    SELECT cdi.ingredient_id::text || ':' || COALESCE(ROUND(COALESCE(cdi.strength_mg, cdi.normalized_value, cdi.strength_value), 4)::text, '') || ':' || LOWER(COALESCE(CASE WHEN cdi.strength_mg IS NOT NULL THEN 'mg' ELSE COALESCE(cdi.normalized_unit, cdi.strength_unit, '') END, '')) || '/' || COALESCE(ROUND(cdi.denominator_value, 4)::text, '') || ':' || LOWER(COALESCE(cdi.denominator_unit, ''))
                    FROM {self.g}.clinical_drug_ingredients cdi
                    WHERE cdi.clinical_drug_id = cd.clinical_drug_id
                    ORDER BY cdi.ingredient_id ASC
                ), ARRAY[]::text[]) AS ing_sig,
                COALESCE(ARRAY(
                    SELECT cdr.route_id::text
                    FROM {self.g}.clinical_drug_routes cdr
                    WHERE cdr.clinical_drug_id = cd.clinical_drug_id
                    ORDER BY cdr.route_id ASC
                ), ARRAY[]::text[]) AS route_ids,
                (
                    SELECT p_cur.branded_drug_id IS NOT NULL
                    FROM {self.g}.presentations p_cur
                    WHERE p_cur.presentation_id = %s::uuid
                    LIMIT 1
                ) AS has_brand,
                (
                    SELECT bf_bd.brand_family_id::text
                    FROM {self.g}.presentations p_cur
                    JOIN {self.g}.branded_drugs bf_bd ON bf_bd.branded_drug_id = p_cur.branded_drug_id
                    WHERE p_cur.presentation_id = %s::uuid
                    LIMIT 1
                ) AS brand_family_id
            FROM {self.g}.clinical_drugs cd
            LEFT JOIN {self.g}.dose_forms df ON df.dose_form_id = cd.dose_form_id
            WHERE cd.clinical_drug_id = %s::uuid
            LIMIT 1
            """,
            (pid, pid, cid),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        base_cd = base_rows[0] if base_rows else {"dose_form_id": None, "ing_ids": [], "ing_sig": [], "route_ids": [], "ingredient_count": 0}
        base_cd["routes"] = self.get_clinical_drug_routes(
            tenant_id=tenant_id,
            user_subject=user_subject,
            clinical_drug_id=cid,
        )

        exact_rows = self._q(
            f"""
            SELECT
                vc.*,
                'exact_equivalent'::text AS candidate_tier,
                (hf.formulary_id IS NOT NULL) AS in_hospital_formulary,
                hf.formulary_id AS hospital_formulary_id,
                hps.mrp AS hospital_mrp,
                hps.stock_qty AS hospital_stock_qty,
                hps.availability_status AS hospital_availability_status
            FROM {self.g}.v_composition_candidates vc
            LEFT JOIN {self.g}.hospital_formulary hf
              ON hf.tenant_id = {self.g}.fn_current_tenant_id()
             AND hf.presentation_id = vc.presentation_id
             AND hf.is_active = TRUE
            LEFT JOIN {self.g}.hospital_pricing_stock hps
              ON hps.tenant_id = hf.tenant_id AND hps.formulary_id = hf.formulary_id
            WHERE vc.clinical_drug_id = %s::uuid
              AND vc.presentation_id <> %s::uuid
            ORDER BY (hf.formulary_id IS NOT NULL) DESC, vc.price_per_unit ASC NULLS LAST, vc.mrp ASC NULLS LAST, vc.presentation_name ASC
            LIMIT %s OFFSET %s
            """,
            (cid, pid, limit + 1, offset),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )

        alt_rows: list[dict[str, Any]] = []
        if policy in ("same_ingredient_and_form", "same_ingredients") and base_cd["ing_ids"]:
            form_cond = "AND cd.dose_form_id IS NOT DISTINCT FROM %s::uuid" if policy == "same_ingredient_and_form" else ""
            base_rel = base_cd.get("release_characteristic")
            base_sig = base_cd.get("ing_sig") or []
            base_routes = base_cd.get("route_ids") or []
            route_cond = (
                f"AND (NOT EXISTS (SELECT 1 FROM {self.g}.clinical_drug_routes cdr_chk WHERE cdr_chk.clinical_drug_id = cd.clinical_drug_id) "
                f"OR COALESCE(ARRAY(SELECT cdr2.route_id::text FROM {self.g}.clinical_drug_routes cdr2 WHERE cdr2.clinical_drug_id = cd.clinical_drug_id ORDER BY cdr2.route_id ASC), ARRAY[]::text[]) = %s::text[])"
                if base_routes
                else ""
            )
            route_compat_sql = (
                f"CASE WHEN COALESCE(ARRAY(SELECT cdr2.route_id::text FROM {self.g}.clinical_drug_routes cdr2 WHERE cdr2.clinical_drug_id = cd.clinical_drug_id ORDER BY cdr2.route_id ASC), ARRAY[]::text[]) = %s::text[] "
                f"THEN 'matched' ELSE 'unknown_candidate_route' END AS route_compatibility"
                if base_routes
                else "'base_route_unknown'::text AS route_compatibility"
            )
            alt_params: list[Any] = [
                base_cd["dose_form_id"],
                base_rel,
                base_sig,
                base_cd["dose_form_id"],
                base_rel,
            ]
            if base_routes:
                alt_params.append(base_routes)
            alt_params.extend([cid, int(base_cd["ingredient_count"])])
            if policy == "same_ingredient_and_form":
                alt_params.append(base_cd["dose_form_id"])
            if base_routes:
                alt_params.append(base_routes)
            alt_params.extend([base_cd["ing_ids"], limit + 1, offset])

            alt_rows = self._q(
                f"""
                SELECT
                    cd.clinical_drug_id,
                    cd.abdm_generic_sctid::TEXT AS abdm_generic_sctid,
                    cd.canonical_name,
                    cd.salt_composition_display,
                    cd.snomed_edition,
                    cd.snomed_release_version,
                    cd.snomed_effective_time,
                    cd.snomed_is_active,
                    df.name AS dosage_form,
                    cd.release_characteristic,
                    p.presentation_id,
                    p.presentation_name,
                    bd.brand_drug_name,
                    mfr.party_name AS manufacturer_name,
                    so.source_code,
                    so.mrp,
                    so.price_per_unit,
                    so.availability_status,
                    so.fresh_until,
                    so.verification_status,
                    CASE
                        WHEN cd.dose_form_id IS NOT DISTINCT FROM %s::uuid
                         AND COALESCE(cd.release_characteristic, '') = COALESCE(%s, '')
                         AND COALESCE(ARRAY(
                             SELECT cdi_cmp.ingredient_id::text || ':' || COALESCE(ROUND(COALESCE(cdi_cmp.strength_mg, cdi_cmp.normalized_value, cdi_cmp.strength_value), 4)::text, '') || ':' || LOWER(COALESCE(CASE WHEN cdi_cmp.strength_mg IS NOT NULL THEN 'mg' ELSE COALESCE(cdi_cmp.normalized_unit, cdi_cmp.strength_unit, '') END, '')) || '/' || COALESCE(ROUND(cdi_cmp.denominator_value, 4)::text, '') || ':' || LOWER(COALESCE(cdi_cmp.denominator_unit, ''))
                             FROM {self.g}.clinical_drug_ingredients cdi_cmp
                             WHERE cdi_cmp.clinical_drug_id = cd.clinical_drug_id
                             ORDER BY cdi_cmp.ingredient_id ASC
                         ), ARRAY[]::text[]) <> %s::text[]
                        THEN 'strength_alternative'
                        WHEN cd.dose_form_id IS NOT DISTINCT FROM %s::uuid
                         AND COALESCE(cd.release_characteristic, '') = COALESCE(%s, '')
                        THEN 'exact_equivalent'
                        ELSE 'form_or_release_variant'
                    END AS candidate_tier,
                    {route_compat_sql},
                    (hf.formulary_id IS NOT NULL) AS in_hospital_formulary,
                    hf.formulary_id AS hospital_formulary_id,
                    hps.mrp AS hospital_mrp,
                    hps.stock_qty AS hospital_stock_qty
                FROM {self.g}.clinical_drugs cd
                JOIN {self.g}.presentations p ON p.clinical_drug_id = cd.clinical_drug_id AND p.status = 'active'
                LEFT JOIN {self.g}.dose_forms df ON df.dose_form_id = cd.dose_form_id
                LEFT JOIN {self.g}.branded_drugs bd ON bd.branded_drug_id = p.branded_drug_id
                LEFT JOIN {self.g}.parties mfr ON mfr.party_id = p.manufacturer_id
                LEFT JOIN LATERAL (
                    SELECT src.source_code, o.mrp, o.price_per_unit, o.availability_status, o.fresh_until, o.verification_status
                    FROM {self.g}.source_offers o
                    JOIN {self.g}.sources src ON src.source_id = o.source_id
                    WHERE o.presentation_id = p.presentation_id
                      AND o.verification_status <> 'rejected'
                      AND {self.g}.fn_can_access_source(o.source_id, o.data_classification)
                      AND (o.fresh_until IS NULL OR o.fresh_until > NOW())
                    ORDER BY o.price_per_unit ASC NULLS LAST, o.mrp ASC NULLS LAST
                    LIMIT 1
                ) so ON TRUE
                LEFT JOIN {self.g}.hospital_formulary hf
                  ON hf.tenant_id = {self.g}.fn_current_tenant_id()
                 AND hf.presentation_id = p.presentation_id
                 AND hf.is_active = TRUE
                LEFT JOIN {self.g}.hospital_pricing_stock hps
                  ON hps.tenant_id = hf.tenant_id AND hps.formulary_id = hf.formulary_id
                WHERE cd.status = 'active'
                  AND cd.clinical_drug_id <> %s::uuid
                  AND cd.ingredient_count = %s
                  {form_cond}
                  {route_cond}
                  AND (
                      SELECT ARRAY(
                          SELECT cdi2.ingredient_id::text
                          FROM {self.g}.clinical_drug_ingredients cdi2
                          WHERE cdi2.clinical_drug_id = cd.clinical_drug_id
                          ORDER BY cdi2.ingredient_id ASC
                      )
                  ) = %s::text[]
                ORDER BY (hf.formulary_id IS NOT NULL) DESC, so.price_per_unit ASC NULLS LAST, p.presentation_name ASC
                LIMIT %s OFFSET %s
                """,
                alt_params,
                tenant_id=tenant_id,
                user_subject=user_subject,
            )

        brand_family_rows: list[dict[str, Any]] = []
        if base_cd.get("brand_family_id"):
            brand_family_rows = self._q(
                f"""
                SELECT
                    cd.clinical_drug_id,
                    cd.abdm_generic_sctid::TEXT AS abdm_generic_sctid,
                    cd.canonical_name,
                    cd.salt_composition_display,
                    df.name AS dosage_form,
                    p.presentation_id,
                    p.presentation_name,
                    bd.brand_drug_name,
                    'brand_family_sibling'::text AS candidate_tier,
                    (hf.formulary_id IS NOT NULL) AS in_hospital_formulary
                FROM {self.g}.branded_drugs bd
                JOIN {self.g}.presentations p ON p.branded_drug_id = bd.branded_drug_id AND p.status = 'active'
                JOIN {self.g}.clinical_drugs cd ON cd.clinical_drug_id = p.clinical_drug_id AND cd.status = 'active'
                LEFT JOIN {self.g}.dose_forms df ON df.dose_form_id = cd.dose_form_id
                LEFT JOIN {self.g}.hospital_formulary hf
                  ON hf.tenant_id = {self.g}.fn_current_tenant_id()
                 AND hf.presentation_id = p.presentation_id
                 AND hf.is_active = TRUE
                WHERE bd.brand_family_id = %s::uuid
                  AND p.presentation_id <> %s::uuid
                  AND cd.clinical_drug_id <> %s::uuid
                ORDER BY p.presentation_name ASC
                LIMIT %s OFFSET %s
                """,
                (base_cd["brand_family_id"], pid, cid, limit, offset),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )

        for r in alt_rows:
            if r.get("route_compatibility") == "unknown_candidate_route":
                r["route_warning"] = "Candidate route of administration is not recorded; verify route before clinical substitution."
        seen_exact = {str(r.get("presentation_id") or "") for r in exact_rows}
        extra_exacts = [
            r for r in alt_rows[:limit]
            if r.get("candidate_tier") == "exact_equivalent" and str(r.get("presentation_id") or "") not in seen_exact
        ]
        strength_alts = [r for r in alt_rows[:limit] if r.get("candidate_tier") == "strength_alternative"]
        form_vars = [r for r in alt_rows[:limit] if r.get("candidate_tier") == "form_or_release_variant"]
        return {
            "presentation_id": pid,
            "clinical_drug_id": cid,
            "redirected_from_merged_id": redirected_from,
            "base_clinical_drug": base_cd,
            "policy_applied": policy,
            "items": (exact_rows + extra_exacts)[:limit],
            "alternatives": strength_alts,
            "form_variants": form_vars,
            "brand_family_siblings": brand_family_rows,
            "limit": limit,
            "offset": offset,
            "has_more": (len(exact_rows) > limit) or (len(alt_rows) > limit),
        }

