"""Ingredient, composition, nomenclature mapping, party/formulary, and rolled-up provenance queries."""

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


class ProvenanceQueriesMixin:
    """Ingredient, nomenclature, party/formulary, and rolled-up provenance queries."""

    def list_ingredients(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        q: str | None,
        limit: int,
        offset: int,
    ) -> dict[str, Any]:
        params: list[Any] = []
        where_extra = ""
        if q:
            where_extra = " AND (i.ingredient_name ILIKE %s ESCAPE '\\' OR i.ingredient_slug ILIKE %s ESCAPE '\\' OR similarity(LOWER(i.ingredient_name), %s) >= 0.25)"
            pat = f"%{escape_like(q)}%"
            params.extend([pat, pat, q.lower()])
        params.extend([limit + 1, offset])
        rows = self._q(
            f"""
            SELECT
                i.ingredient_id,
                i.snomed_sctid::TEXT AS snomed_sctid,
                i.ingredient_name,
                i.ingredient_slug,
                i.snomed_edition,
                i.snomed_release_version,
                i.snomed_is_active,
                i.cas_number,
                i.unii,
                COUNT(DISTINCT cdi.clinical_drug_id) AS clinical_drug_count
            FROM {self.g}.ingredients i
            LEFT JOIN {self.g}.clinical_drug_ingredients cdi ON cdi.ingredient_id = i.ingredient_id
            WHERE i.status = 'active'{where_extra}
            GROUP BY i.ingredient_id
            ORDER BY clinical_drug_count DESC, i.ingredient_name ASC
            LIMIT %s OFFSET %s
            """,
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {"items": rows[:limit], "limit": limit, "offset": offset, "has_more": len(rows) > limit}

    def search_medicines_by_ingredient(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        ingredient_identifier: str,
        strength: Decimal | None,
        min_strength: Decimal | None,
        max_strength: Decimal | None,
        lt_strength: Decimal | None,
        gt_strength: Decimal | None,
        unit: str | None,
        sources: Sequence[str] | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> dict[str, Any]:
        norm_unit = normalize_strength_unit(unit)
        mass_factor = mass_unit_factor_to_mg(norm_unit)
        filters: list[str] = []
        params: list[Any] = []

        as_uuid = parse_uuid_or_none(ingredient_identifier)
        if as_uuid is not None:
            active_ing, _ = self._follow_merge_chain(
                tenant_id=tenant_id,
                user_subject=user_subject,
                table="ingredients",
                id_col="ingredient_id",
                target_id=as_uuid,
            )
            filters.append("cdi.ingredient_id = %s::uuid")
            params.append(active_ing)
        else:
            filters.append("(LOWER(i.ingredient_slug) = LOWER(%s) OR i.ingredient_name ILIKE %s ESCAPE '\\')")
            params.extend([ingredient_identifier, f"%{escape_like(ingredient_identifier)}%"])

        src_clause, src_params = self._build_source_scope_clause(sources, alias="am")
        if src_clause:
            filters.append(src_clause)
            params.extend(src_params)

        def _append_cmp(op: str, val: Decimal | None) -> None:
            if val is None:
                return
            if mass_factor is not None:
                filters.append(f"cdi.strength_mg IS NOT NULL AND cdi.strength_mg {op} %s")
                params.append(val * mass_factor)
            elif norm_unit:
                filters.append(
                    f"LOWER(COALESCE(cdi.normalized_unit, cdi.strength_unit, '')) = LOWER(%s) "
                    f"AND COALESCE(cdi.normalized_value, cdi.strength_value) {op} %s"
                )
                params.extend([norm_unit, val])
            else:
                filters.append(f"cdi.strength_value IS NOT NULL AND cdi.strength_value {op} %s")
                params.append(val)

        _append_cmp("=", strength)
        _append_cmp(">=", min_strength)
        _append_cmp("<=", max_strength)
        _append_cmp("<", lt_strength)
        _append_cmp(">", gt_strength)

        params.extend([limit + 1, offset])
        rows = self._q(
            f"""
            SELECT DISTINCT ON (am.presentation_id)
                am.presentation_id, am.presentation_name, am.clinical_drug_id,
                am.abdm_generic_sctid, am.canonical_name, am.salt_composition_display,
                am.dosage_form, am.brand_drug_name, am.manufacturer_name,
                am.source_code, am.mrp, am.price_per_unit, am.availability_status,
                am.hospital_formulary_id, am.hospital_mrp,
                cdi.ingredient_id, cdi.ingredient_name, cdi.strength_raw,
                cdi.strength_value, cdi.strength_unit, cdi.strength_mg
            FROM {self.g}.api_medicines am
            JOIN {self.g}.clinical_drug_ingredients cdi ON cdi.clinical_drug_id = am.clinical_drug_id
            JOIN {self.g}.ingredients i ON i.ingredient_id = cdi.ingredient_id
            WHERE {' AND '.join(filters)}
            ORDER BY am.presentation_id ASC
            LIMIT %s OFFSET %s
            """,
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {"items": rows[:limit], "limit": limit, "offset": offset, "has_more": len(rows) > limit}

    def search_medicines_by_composition(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        ingredients: Sequence[dict[str, Any]],
        exact_match: bool = True,
        dosage_form: str | None = None,
        sources: Sequence[str] | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> dict[str, Any]:
        """Match medicines by multi-ingredient salt composition (exact combo or contains-all)."""
        resolved_ids: list[str] = []
        strength_filters_sql: list[str] = []
        strength_params: list[Any] = []

        for item in ingredients:
            ident = str(item["identifier"]).strip()
            as_uuid = parse_uuid_or_none(ident)
            if as_uuid is not None:
                ing_id = as_uuid
            else:
                found = self._q(
                    f"""
                    SELECT ingredient_id::text AS id
                    FROM {self.g}.ingredients
                    WHERE status = 'active'
                      AND (LOWER(ingredient_slug) = LOWER(%s) OR LOWER(ingredient_name) = LOWER(%s))
                    LIMIT 1
                    """,
                    (ident, ident),
                    tenant_id=tenant_id,
                    user_subject=user_subject,
                )
                if not found:
                    return {"items": [], "limit": limit, "offset": offset, "has_more": False}
                ing_id = found[0]["id"]

            resolved_ids.append(ing_id)
            raw_s_val = item.get("strength_value")
            raw_s_unit = item.get("strength_unit")
            raw_s_mg = item.get("strength_mg")
            raw_d_val = item.get("denominator_value")
            raw_d_unit = item.get("denominator_unit")

            denom_unit = normalize_strength_unit(raw_d_unit) if raw_d_unit else None
            denom_val = (
                Decimal(str(raw_d_val))
                if raw_d_val is not None
                else (Decimal("1") if denom_unit else None)
            )

            if denom_unit is not None:
                # Concentration matching (e.g. 125 mg / 5 ml or 125 mg / 1 ml)
                if raw_s_val is not None:
                    num_unit_raw = raw_s_unit or "mg"
                    num_unit = normalize_strength_unit(num_unit_raw) or str(num_unit_raw).strip().lower()
                    num_val = Decimal(str(raw_s_val))
                    factor = mass_unit_factor_to_mg(num_unit)
                    if factor is not None:
                        num_val = num_val * factor
                        num_unit = "mg"
                elif raw_s_mg is not None:
                    num_val = Decimal(str(raw_s_mg))
                    num_unit = "mg"
                else:
                    num_val = None
                    num_unit = None

                conds = [
                    "cdi_st.clinical_drug_id = cd.clinical_drug_id",
                    "cdi_st.ingredient_id = %s::uuid",
                    "LOWER(COALESCE(cdi_st.denominator_unit, '')) = LOWER(%s)",
                    "cdi_st.denominator_value IS NOT NULL",
                    "ABS(cdi_st.denominator_value - %s) <= GREATEST(0.001, %s * 0.01)",
                ]
                c_params: list[Any] = [ing_id, denom_unit, denom_val, denom_val]
                if num_val is not None and num_unit:
                    if num_unit == "mg":
                        conds.append(
                            """(
                                (cdi_st.strength_mg IS NOT NULL AND ABS(cdi_st.strength_mg - %s) <= GREATEST(0.01, %s * 0.01))
                                OR (
                                    LOWER(COALESCE(cdi_st.normalized_unit, cdi_st.strength_unit, '')) = 'mg'
                                    AND COALESCE(cdi_st.normalized_value, cdi_st.strength_value) IS NOT NULL
                                    AND ABS(COALESCE(cdi_st.normalized_value, cdi_st.strength_value) - %s) <= GREATEST(0.01, %s * 0.01)
                                )
                            )"""
                        )
                        c_params.extend([num_val, num_val, num_val, num_val])
                    else:
                        conds.append(
                            """(
                                LOWER(COALESCE(cdi_st.normalized_unit, cdi_st.strength_unit, '')) = LOWER(%s)
                                AND COALESCE(cdi_st.normalized_value, cdi_st.strength_value) IS NOT NULL
                                AND ABS(COALESCE(cdi_st.normalized_value, cdi_st.strength_value) - %s) <= GREATEST(0.01, %s * 0.01)
                            )"""
                        )
                        c_params.extend([num_unit, num_val, num_val])
                strength_filters_sql.append(f"EXISTS (SELECT 1 FROM {self.g}.clinical_drug_ingredients cdi_st WHERE {' AND '.join(conds)})")
                strength_params.extend(c_params)
            elif raw_s_val is not None and raw_s_unit:
                num_unit = normalize_strength_unit(raw_s_unit) or str(raw_s_unit).strip().lower()
                num_val = Decimal(str(raw_s_val))
                factor = mass_unit_factor_to_mg(num_unit)
                if factor is not None:
                    mg_val = num_val * factor
                    strength_filters_sql.append(
                        f"""EXISTS (
                            SELECT 1 FROM {self.g}.clinical_drug_ingredients cdi_st
                            WHERE cdi_st.clinical_drug_id = cd.clinical_drug_id
                              AND cdi_st.ingredient_id = %s::uuid
                              AND cdi_st.denominator_unit IS NULL
                              AND cdi_st.strength_mg IS NOT NULL
                              AND ABS(cdi_st.strength_mg - %s) <= GREATEST(0.01, %s * 0.01)
                        )"""
                    )
                    strength_params.extend([ing_id, mg_val, mg_val])
                else:
                    strength_filters_sql.append(
                        f"""EXISTS (
                            SELECT 1 FROM {self.g}.clinical_drug_ingredients cdi_st
                            WHERE cdi_st.clinical_drug_id = cd.clinical_drug_id
                              AND cdi_st.ingredient_id = %s::uuid
                              AND cdi_st.denominator_unit IS NULL
                              AND LOWER(COALESCE(cdi_st.normalized_unit, cdi_st.strength_unit, '')) = LOWER(%s)
                              AND COALESCE(cdi_st.normalized_value, cdi_st.strength_value) IS NOT NULL
                              AND ABS(COALESCE(cdi_st.normalized_value, cdi_st.strength_value) - %s) <= GREATEST(0.01, %s * 0.01)
                        )"""
                    )
                    strength_params.extend([ing_id, num_unit, num_val, num_val])
            elif raw_s_mg is not None:
                mg_val = Decimal(str(raw_s_mg))
                strength_filters_sql.append(
                    f"""EXISTS (
                        SELECT 1 FROM {self.g}.clinical_drug_ingredients cdi_st
                        WHERE cdi_st.clinical_drug_id = cd.clinical_drug_id
                          AND cdi_st.ingredient_id = %s::uuid
                          AND cdi_st.denominator_unit IS NULL
                          AND cdi_st.strength_mg IS NOT NULL
                          AND ABS(cdi_st.strength_mg - %s) <= GREATEST(0.01, %s * 0.01)
                    )"""
                )
                strength_params.extend([ing_id, mg_val, mg_val])

        unique_ids = sorted(set(resolved_ids))
        filters: list[str] = ["cd.status = 'active'"]
        params: list[Any] = []

        if exact_match:
            filters.append("cd.ingredient_count = %s")
            params.append(len(unique_ids))

        filters.append(
            f"""(
                SELECT COUNT(DISTINCT cdi_m.ingredient_id)
                FROM {self.g}.clinical_drug_ingredients cdi_m
                WHERE cdi_m.clinical_drug_id = cd.clinical_drug_id
                  AND cdi_m.ingredient_id = ANY(%s::uuid[])
            ) = %s"""
        )
        params.extend([unique_ids, len(unique_ids)])
        filters.extend(strength_filters_sql)
        params.extend(strength_params)

        if dosage_form:
            filters.append("LOWER(COALESCE(am.dosage_form, '')) = LOWER(%s)")
            params.append(dosage_form)

        src_clause, src_params = self._build_source_scope_clause(sources, alias="am")
        if src_clause:
            filters.append(src_clause)
            params.extend(src_params)

        params.extend([limit + 1, offset])
        rows = self._q(
            f"""
            SELECT
                am.presentation_id, am.presentation_name, am.clinical_drug_id,
                am.abdm_generic_sctid, am.abdm_brand_sctid, am.dosage_form_sctid,
                am.legacy_medicine_id, am.gtin_ean, am.hospital_local_drug_code,
                am.canonical_name, am.salt_composition_display,
                am.dosage_form, am.brand_drug_name, am.manufacturer_name,
                am.source_code, am.mrp, am.price_per_unit, am.availability_status,
                am.hospital_formulary_id, am.hospital_mrp
            FROM {self.g}.api_medicines am
            JOIN {self.g}.clinical_drugs cd ON cd.clinical_drug_id = am.clinical_drug_id
            WHERE {' AND '.join(filters)}
            ORDER BY (am.hospital_formulary_id IS NOT NULL) DESC, am.price_per_unit ASC NULLS LAST, am.presentation_name ASC
            LIMIT %s OFFSET %s
            """,
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {"items": rows[:limit], "limit": limit, "offset": offset, "has_more": len(rows) > limit}

    def get_nomenclature_mapping(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        identifier: str,
        show_unverified_crosswalks: bool = False,
    ) -> dict[str, Any]:
        """Retrieve existing canonical crosswalk links and candidate ABDM nomenclature matches by ingredients."""
        pid, cid = self._resolve_presentation_keys(
            tenant_id=tenant_id,
            user_subject=user_subject,
            identifier=identifier,
        )
        allowed_statuses = (
            ("auto_approved", "approved", "pending_review")
            if show_unverified_crosswalks
            else ("auto_approved", "approved")
        )
        crosswalks = self._q(
            f"""
            SELECT
                cc.crosswalk_id, cc.entity_type, cc.match_method,
                cc.confidence_score, cc.verification_status, cc.mapping_validity_status,
                s.source_code, smr.external_record_id,
                cd.abdm_generic_sctid::TEXT AS abdm_generic_sctid,
                cd.canonical_name, cd.snomed_edition, cd.snomed_release_version, cd.snomed_is_active
            FROM {self.g}.canonical_crosswalk cc
            JOIN {self.g}.sources s ON s.source_id = cc.source_id
            JOIN {self.g}.source_medicine_records smr ON smr.source_record_uuid = cc.source_record_uuid
            LEFT JOIN {self.g}.presentations p ON p.presentation_id = %s::uuid
            LEFT JOIN {self.g}.clinical_drugs cd ON cd.clinical_drug_id = COALESCE(cc.clinical_drug_id, %s::uuid)
            WHERE cc.mapping_validity_status = 'current'
              AND cc.verification_status = ANY(%s::text[])
              AND (
                  cc.presentation_id = %s::uuid
                  OR cc.clinical_drug_id = %s::uuid
                  OR (p.branded_drug_id IS NOT NULL AND cc.branded_drug_id = p.branded_drug_id)
              )
            ORDER BY cc.confidence_score DESC
            """,
            (pid, cid, list(allowed_statuses), pid, cid),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        src_cd = self._q(
            f"""
            SELECT
                cd.clinical_drug_id::text AS clinical_drug_id,
                cd.abdm_generic_sctid::TEXT AS abdm_generic_sctid,
                cd.canonical_name, cd.salt_composition_display,
                cd.snomed_edition, cd.snomed_release_version, cd.snomed_is_active,
                df.name AS dosage_form,
                COALESCE(ARRAY(
                    SELECT cdi.ingredient_id::text
                    FROM {self.g}.clinical_drug_ingredients cdi
                    WHERE cdi.clinical_drug_id = cd.clinical_drug_id
                    ORDER BY cdi.ingredient_id ASC
                ), ARRAY[]::text[]) AS ing_ids,
                COALESCE(ARRAY(
                    SELECT cdi.strength_mg
                    FROM {self.g}.clinical_drug_ingredients cdi
                    WHERE cdi.clinical_drug_id = cd.clinical_drug_id
                    ORDER BY cdi.ingredient_id ASC
                ), ARRAY[]::numeric[]) AS ing_strengths_mg
            FROM {self.g}.clinical_drugs cd
            LEFT JOIN {self.g}.dose_forms df ON df.dose_form_id = cd.dose_form_id
            WHERE cd.clinical_drug_id = %s::uuid
            LIMIT 1
            """,
            (cid,),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        candidates: list[dict[str, Any]] = []
        base = src_cd[0] if src_cd else None
        if base and base["ing_ids"]:
            candidates = self._q(
                f"""
                SELECT
                    cd.clinical_drug_id,
                    cd.abdm_generic_sctid::TEXT AS abdm_generic_sctid,
                    cd.canonical_name,
                    df.name AS dosage_form,
                    cd.snomed_edition, cd.snomed_release_version, cd.snomed_is_active,
                    COALESCE(ARRAY(
                        SELECT cdi3.strength_mg
                        FROM {self.g}.clinical_drug_ingredients cdi3
                        WHERE cdi3.clinical_drug_id = cd.clinical_drug_id
                        ORDER BY cdi3.ingredient_id ASC
                    ), ARRAY[]::numeric[]) AS ing_strengths_mg
                FROM {self.g}.clinical_drugs cd
                LEFT JOIN {self.g}.dose_forms df ON df.dose_form_id = cd.dose_form_id
                WHERE cd.status = 'active'
                  AND cd.abdm_generic_sctid IS NOT NULL
                  AND (
                      SELECT ARRAY(
                          SELECT cdi2.ingredient_id::text
                          FROM {self.g}.clinical_drug_ingredients cdi2
                          WHERE cdi2.clinical_drug_id = cd.clinical_drug_id
                          ORDER BY cdi2.ingredient_id ASC
                      )
                  ) = %s::text[]
                LIMIT 10
                """,
                (base["ing_ids"],),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )

        return {
            "presentation_id": pid,
            "clinical_drug": base,
            "crosswalks": crosswalks,
            "abdm_nomenclature_candidates": candidates,
        }


    def list_parties(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        role: str | None,
        q: str | None,
        limit: int,
        offset: int,
    ) -> dict[str, Any]:
        filters: list[str] = []
        params: list[Any] = []
        if q:
            filters.append("(pa.party_name ILIKE %s ESCAPE '\\' OR similarity(LOWER(pa.party_name), %s) >= 0.25)")
            params.extend([f"%{escape_like(q)}%", q.lower()])
        if role == "manufacturer":
            join_clause = f"JOIN (SELECT manufacturer_id AS pid, presentation_id FROM {self.g}.presentations WHERE manufacturer_id IS NOT NULL) pr ON pr.pid = pa.party_id"
        elif role == "marketer":
            join_clause = f"JOIN (SELECT marketer_id AS pid, presentation_id FROM {self.g}.presentations WHERE marketer_id IS NOT NULL) pr ON pr.pid = pa.party_id"
        else:
            join_clause = (
                f"LEFT JOIN (SELECT manufacturer_id AS pid, presentation_id FROM {self.g}.presentations WHERE manufacturer_id IS NOT NULL "
                f"UNION ALL SELECT marketer_id AS pid, presentation_id FROM {self.g}.presentations WHERE marketer_id IS NOT NULL) pr ON pr.pid = pa.party_id"
            )
        where_sql = f"WHERE {' AND '.join(filters)}" if filters else ""
        params.extend([limit + 1, offset])
        rows = self._q(
            f"""
            SELECT
                pa.party_id, pa.abdm_supplier_sctid::TEXT AS abdm_supplier_sctid,
                pa.party_name, pa.normalized_slug, pa.country,
                COUNT(DISTINCT pr.presentation_id) AS presentation_count
            FROM {self.g}.parties pa
            {join_clause}
            {where_sql}
            GROUP BY pa.party_id
            ORDER BY presentation_count DESC, pa.party_name ASC
            LIMIT %s OFFSET %s
            """,
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {"items": rows[:limit], "limit": limit, "offset": offset, "has_more": len(rows) > limit}

    def medicines_by_party(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        party_name: str,
        role: str | None,
        sources: Sequence[str] | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> dict[str, Any]:
        pat = f"%{escape_like(party_name)}%"
        low = party_name.lower()
        if role == "manufacturer":
            cond = "(mfr.party_name ILIKE %s ESCAPE '\\' OR similarity(LOWER(COALESCE(mfr.party_name, '')), %s) >= 0.30)"
            params: list[Any] = [pat, low]
        elif role == "marketer":
            cond = "(mkt.party_name ILIKE %s ESCAPE '\\' OR similarity(LOWER(COALESCE(mkt.party_name, '')), %s) >= 0.30)"
            params = [pat, low]
        else:
            cond = "(mfr.party_name ILIKE %s ESCAPE '\\' OR mkt.party_name ILIKE %s ESCAPE '\\' OR similarity(LOWER(COALESCE(mfr.party_name, '')), %s) >= 0.30 OR similarity(LOWER(COALESCE(mkt.party_name, '')), %s) >= 0.30)"
            params = [pat, pat, low, low]

        filters: list[str] = [cond]
        src_clause, src_params = self._build_source_scope_clause(sources, alias="am")
        if src_clause:
            filters.append(src_clause)
            params.extend(src_params)

        params.extend([limit + 1, offset])
        rows = self._q(
            f"""
            SELECT
                am.presentation_id, am.presentation_name, am.clinical_drug_id,
                am.canonical_name, am.salt_composition_display,
                am.manufacturer_name, am.marketer_name,
                am.source_code, am.mrp, am.price_per_unit, am.availability_status,
                am.hospital_formulary_id, am.hospital_mrp
            FROM {self.g}.api_medicines am
            JOIN {self.g}.presentations p ON p.presentation_id = am.presentation_id
            LEFT JOIN {self.g}.parties mfr ON mfr.party_id = p.manufacturer_id
            LEFT JOIN {self.g}.parties mkt ON mkt.party_id = p.marketer_id
            WHERE {' AND '.join(filters)}
            ORDER BY am.presentation_name ASC, am.presentation_id ASC
            LIMIT %s OFFSET %s
            """,
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {"items": rows[:limit], "limit": limit, "offset": offset, "has_more": len(rows) > limit}

    def list_hospital_formulary(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        q: str | None,
        availability_status: str | None,
        limit: int,
        offset: int,
    ) -> dict[str, Any]:
        filters: list[str] = ["hf.tenant_id = %s::uuid"]
        params: list[Any] = [tenant_id]
        if q:
            pat = f"%{escape_like(q)}%"
            filters.append(
                "(hf.local_name ILIKE %s ESCAPE '\\' OR hf.local_drug_code ILIKE %s ESCAPE '\\' "
                "OR COALESCE(cd.canonical_name, '') ILIKE %s ESCAPE '\\' "
                "OR similarity(LOWER(hf.local_name), %s) >= 0.25)"
            )
            params.extend([pat, pat, pat, q.lower()])
        if availability_status:
            filters.append("LOWER(COALESCE(hps.availability_status, '')) = LOWER(%s)")
            params.append(availability_status)
        params.extend([limit + 1, offset])
        rows = self._q(
            f"""
            SELECT
                hf.formulary_id, hf.tenant_id, hf.local_drug_code, hf.local_name,
                hf.clinical_drug_id, cd.canonical_name,
                hf.branded_drug_id, bd.brand_drug_name,
                hf.presentation_id, p.presentation_name,
                hf.formulary_status, hf.is_active,
                hps.mrp, hps.procurement_cost, hps.stock_qty, hps.availability_status,
                hps.updated_at AS stock_updated_at
            FROM {self.g}.hospital_formulary hf
            LEFT JOIN {self.g}.hospital_pricing_stock hps
              ON hps.tenant_id = hf.tenant_id AND hps.formulary_id = hf.formulary_id
            LEFT JOIN {self.g}.clinical_drugs cd ON cd.clinical_drug_id = hf.clinical_drug_id
            LEFT JOIN {self.g}.branded_drugs bd ON bd.branded_drug_id = hf.branded_drug_id
            LEFT JOIN {self.g}.presentations p ON p.presentation_id = hf.presentation_id
            WHERE {' AND '.join(filters)}
            ORDER BY hf.local_name ASC, hf.formulary_id ASC
            LIMIT %s OFFSET %s
            """,
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {"items": rows[:limit], "limit": limit, "offset": offset, "has_more": len(rows) > limit}

    def fetch_rolled_up_provenance(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        presentation_ids: Sequence[str] = (),
        clinical_drug_ids: Sequence[str] = (),
    ) -> dict[str, Any]:
        """Return rolled-up 1mg, ABDM, SNOMED CT, and hospital source IDs keyed by clinical_drug_id and presentation_id."""
        valid_pids = sorted({p for raw in presentation_ids if (p := parse_uuid_or_none(str(raw)))})
        valid_cids = sorted({c for raw in clinical_drug_ids if (c := parse_uuid_or_none(str(raw)))})
        if not valid_pids and not valid_cids:
            return {"by_clinical_drug": {}, "pres_to_cd": {}}

        pres_to_cd: dict[str, str] = {}
        if valid_pids:
            p_rows = self._q(
                f"""
                SELECT presentation_id::text AS presentation_id, clinical_drug_id::text AS clinical_drug_id
                FROM {self.g}.presentations
                WHERE presentation_id = ANY(%s::uuid[])
                """,
                (valid_pids,),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )
            for row in p_rows:
                pid = str(row.get("presentation_id") or "")
                cid = str(row.get("clinical_drug_id") or "")
                if pid and cid:
                    pres_to_cd[pid] = cid
                    if cid not in valid_cids:
                        valid_cids.append(cid)

        if not valid_cids:
            return {"by_clinical_drug": {}, "pres_to_cd": pres_to_cd}

        cd_rows = self._q(
            f"""
            SELECT
                cd.clinical_drug_id::text AS clinical_drug_id,
                cd.abdm_generic_sctid::text AS abdm_generic_sctid,
                df.snomed_sctid::text AS snomed_dose_form_sctid,
                ARRAY_REMOVE(ARRAY_AGG(DISTINCT i.snomed_sctid::text), NULL) AS snomed_ingredient_sctids,
                ARRAY_REMOVE(ARRAY_AGG(DISTINCT r.snomed_sctid::text), NULL) AS snomed_route_sctids
            FROM {self.g}.clinical_drugs cd
            LEFT JOIN {self.g}.dose_forms df ON df.dose_form_id = cd.dose_form_id
            LEFT JOIN {self.g}.clinical_drug_ingredients cdi ON cdi.clinical_drug_id = cd.clinical_drug_id
            LEFT JOIN {self.g}.ingredients i ON i.ingredient_id = cdi.ingredient_id
            LEFT JOIN {self.g}.clinical_drug_routes cdr ON cdr.clinical_drug_id = cd.clinical_drug_id
            LEFT JOIN {self.g}.routes_of_administration r ON r.route_id = cdr.route_id
            WHERE cd.clinical_drug_id = ANY(%s::uuid[])
            GROUP BY cd.clinical_drug_id, cd.abdm_generic_sctid, df.snomed_sctid
            """,
            (valid_cids,),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )

        rollup_rows = self._q(
            f"""
            WITH
            hosp_links AS MATERIALIZED (
                SELECT p.clinical_drug_id, hf.local_drug_code
                FROM {self.g}.hospital_formulary hf
                JOIN {self.g}.presentations p ON p.presentation_id = hf.presentation_id
                WHERE hf.tenant_id = %s::uuid
                  AND hf.local_drug_code IS NOT NULL
                  AND hf.presentation_id IS NOT NULL
                  AND p.clinical_drug_id = ANY(%s::uuid[])
            )
            SELECT
                c.cid::text AS clinical_drug_id,
                ARRAY(
                    SELECT DISTINCT bd.abdm_brand_sctid::text
                    FROM {self.g}.presentations p
                    JOIN {self.g}.branded_drugs bd ON bd.branded_drug_id = p.branded_drug_id
                    WHERE p.clinical_drug_id = c.cid
                      AND p.branded_drug_id IS NOT NULL
                      AND bd.abdm_brand_sctid IS NOT NULL
                    ORDER BY bd.abdm_brand_sctid::text ASC
                    LIMIT 10
                ) AS abdm_brand_sctids,
                ARRAY(
                    SELECT so.legacy_medicine_id
                    FROM {self.g}.presentations p
                    JOIN {self.g}.source_offers so
                      ON so.presentation_id = p.presentation_id
                     AND {self.g}.fn_can_access_source(so.source_id, so.data_classification)
                    JOIN {self.g}.sources s
                      ON s.source_id = so.source_id
                     AND s.source_code = 'tata_1mg'
                    WHERE p.clinical_drug_id = c.cid
                      AND so.legacy_medicine_id IS NOT NULL
                    ORDER BY so.legacy_medicine_id ASC
                    LIMIT 10
                ) AS tata_1mg_ids,
                ARRAY(
                    SELECT hl.local_drug_code
                    FROM hosp_links hl
                    WHERE hl.clinical_drug_id = c.cid
                    ORDER BY hl.local_drug_code ASC
                    LIMIT 10
                ) AS hospital_local_drug_codes
            FROM UNNEST(%s::uuid[]) AS c(cid)
            """,
            (tenant_id, valid_cids, valid_cids),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )

        by_cd: dict[str, dict[str, Any]] = {}
        for row in cd_rows:
            cid = str(row.get("clinical_drug_id") or "")
            if not cid:
                continue
            entry: dict[str, Any] = {}
            if row.get("abdm_generic_sctid"):
                entry["abdm_generic_sctid"] = str(row["abdm_generic_sctid"])
            if row.get("snomed_dose_form_sctid"):
                entry["snomed_dose_form_sctid"] = str(row["snomed_dose_form_sctid"])
            ing_sctids = sorted({str(x) for x in (row.get("snomed_ingredient_sctids") or []) if x})[:10]
            if ing_sctids:
                entry["snomed_ingredient_sctids"] = ing_sctids
            route_sctids = sorted({str(x) for x in (row.get("snomed_route_sctids") or []) if x})[:10]
            if route_sctids:
                entry["snomed_route_sctids"] = route_sctids
            by_cd[cid] = entry

        for row in rollup_rows:
            cid = str(row.get("clinical_drug_id") or "")
            if not cid:
                continue
            entry = by_cd.setdefault(cid, {})
            brand_sctids = sorted({str(x) for x in (row.get("abdm_brand_sctids") or []) if x})[:10]
            if brand_sctids:
                entry["abdm_brand_sctids"] = brand_sctids
                entry.setdefault("abdm_brand_sctid", brand_sctids[0])
            onemg_ids = sorted({str(x) for x in (row.get("tata_1mg_ids") or []) if x})[:10]
            if onemg_ids:
                entry["tata_1mg_ids"] = onemg_ids
                entry.setdefault("tata_1mg_id", onemg_ids[0])
            hosp_codes = sorted({str(x) for x in (row.get("hospital_local_drug_codes") or []) if x})[:10]
            if hosp_codes:
                entry["hospital_local_drug_codes"] = hosp_codes
                entry.setdefault("hospital_local_drug_code", hosp_codes[0])

        return {"by_clinical_drug": by_cd, "pres_to_cd": pres_to_cd}
