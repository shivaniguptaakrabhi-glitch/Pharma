"""Regimen clinical data, drug-drug interactions, and safety interaction queries."""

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


class ClinicalQueriesMixin:
    """Clinical safety, DDI, and regimen data queries."""

    def fetch_regimen_clinical_data(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        presentation_ids: list[str],
        clinical_drug_ids: list[str],
        ingredient_ids: list[str],
    ) -> dict[str, Any]:
        """Resolve regimen medicines into clinical_drugs, ingredients, pairwise interactions, and safety rows."""
        resolved_drugs: list[dict[str, Any]] = []
        seen_pres_cds: set[str] = set()
        norm_pres_ids: list[str] = []
        for pid_in in presentation_ids:
            active_p, _ = self._follow_merge_chain(
                tenant_id=tenant_id,
                user_subject=user_subject,
                table="presentations",
                id_col="presentation_id",
                target_id=pid_in,
            )
            norm_pres_ids.append(active_p)

        norm_cd_ids: list[str] = []
        for cid_in in clinical_drug_ids:
            active_c, _ = self._follow_merge_chain(
                tenant_id=tenant_id,
                user_subject=user_subject,
                table="clinical_drugs",
                id_col="clinical_drug_id",
                target_id=cid_in,
            )
            norm_cd_ids.append(active_c)

        norm_ing_ids: list[str] = []
        for iid_in in ingredient_ids:
            active_i, _ = self._follow_merge_chain(
                tenant_id=tenant_id,
                user_subject=user_subject,
                table="ingredients",
                id_col="ingredient_id",
                target_id=iid_in,
            )
            norm_ing_ids.append(active_i)

        if norm_pres_ids:
            pres_rows = self._q(
                f"""
                SELECT
                    p.presentation_id::text AS presentation_id,
                    p.presentation_name,
                    cd.clinical_drug_id::text AS clinical_drug_id,
                    cd.canonical_name,
                    cd.contraindication
                FROM {self.g}.presentations p
                JOIN {self.g}.clinical_drugs cd ON cd.clinical_drug_id = p.clinical_drug_id
                WHERE p.status = 'active'
                  AND cd.status = 'active'
                  AND p.presentation_id = ANY(%s::uuid[])
                """,
                (norm_pres_ids,),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )
            resolved_drugs.extend(pres_rows)
            seen_pres_cds = {r["clinical_drug_id"] for r in pres_rows if r.get("clinical_drug_id")}

        if norm_cd_ids:
            extra_cds = [cid for cid in norm_cd_ids if cid not in seen_pres_cds]
            if extra_cds:
                cd_rows = self._q(
                    f"""
                    SELECT
                        NULL::text AS presentation_id,
                        NULL::text AS presentation_name,
                        cd.clinical_drug_id::text AS clinical_drug_id,
                        cd.canonical_name,
                        cd.contraindication
                    FROM {self.g}.clinical_drugs cd
                    WHERE cd.status = 'active'
                      AND cd.clinical_drug_id = ANY(%s::uuid[])
                    """,
                    (extra_cds,),
                    tenant_id=tenant_id,
                    user_subject=user_subject,
                )
                resolved_drugs.extend(cd_rows)

        cd_ids = sorted({r["clinical_drug_id"] for r in resolved_drugs if r.get("clinical_drug_id")})
        drug_ingredients: list[dict[str, Any]] = []
        if cd_ids:
            drug_ingredients = self._q(
                f"""
                SELECT
                    cdi.clinical_drug_id::text AS clinical_drug_id,
                    cdi.ingredient_id::text AS ingredient_id,
                    i.ingredient_name,
                    i.snomed_sctid::TEXT AS snomed_sctid,
                    cdi.strength_raw,
                    cdi.strength_value,
                    cdi.strength_unit,
                    cdi.strength_mg,
                    cdi.normalized_value,
                    cdi.normalized_unit
                FROM {self.g}.clinical_drug_ingredients cdi
                JOIN {self.g}.ingredients i ON i.ingredient_id = cdi.ingredient_id
                WHERE cdi.clinical_drug_id = ANY(%s::uuid[])
                ORDER BY cdi.clinical_drug_id, cdi.ingredient_order
                """,
                (cd_ids,),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )

        direct_ingredients: list[dict[str, Any]] = []
        if norm_ing_ids:
            direct_ingredients = self._q(
                f"""
                SELECT ingredient_id::text AS ingredient_id, ingredient_name, snomed_sctid::TEXT AS snomed_sctid
                FROM {self.g}.ingredients
                WHERE ingredient_id = ANY(%s::uuid[])
                """,
                (norm_ing_ids,),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )

        all_ing_ids = sorted(
            {r["ingredient_id"] for r in drug_ingredients} | {r["ingredient_id"] for r in direct_ingredients}
        )

        ing_interactions: list[dict[str, Any]] = []
        if len(all_ing_ids) >= 2:
            ing_interactions = self._q(
                f"""
                SELECT
                    ii.interaction_id,
                    ii.ingredient_a_id::text AS ingredient_a_id,
                    ia.ingredient_name AS ingredient_a_name,
                    ii.ingredient_b_id::text AS ingredient_b_id,
                    ib.ingredient_name AS ingredient_b_name,
                    ii.severity, ii.effect, ii.advice, s.source_code
                FROM {self.g}.ingredient_interactions ii
                JOIN {self.g}.ingredients ia ON ia.ingredient_id = ii.ingredient_a_id
                JOIN {self.g}.ingredients ib ON ib.ingredient_id = ii.ingredient_b_id
                JOIN {self.g}.sources s ON s.source_id = ii.source_id
                WHERE ii.ingredient_a_id = ANY(%s::uuid[])
                  AND ii.ingredient_b_id = ANY(%s::uuid[])
                ORDER BY ii.severity ASC NULLS LAST
                """,
                (all_ing_ids, all_ing_ids),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )

        safety_advice: list[dict[str, Any]] = []
        food_interactions: list[dict[str, Any]] = []
        drug_interactions: list[dict[str, Any]] = []
        if cd_ids:
            safety_advice = self._q(
                f"""
                SELECT
                    sa.clinical_drug_id::text AS clinical_drug_id,
                    sa.interaction_type, sa.status, sa.description, s.source_code
                FROM {self.g}.clinical_drug_safety_advice sa
                JOIN {self.g}.sources s ON s.source_id = sa.source_id
                WHERE sa.clinical_drug_id = ANY(%s::uuid[]) AND sa.is_current = TRUE
                """,
                (cd_ids,),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )
            food_interactions = self._q(
                f"""
                SELECT
                    fi.clinical_drug_id::text AS clinical_drug_id,
                    fi.factor, fi.severity, fi.effect, fi.advice, s.source_code
                FROM {self.g}.clinical_drug_food_interactions fi
                JOIN {self.g}.sources s ON s.source_id = fi.source_id
                WHERE fi.clinical_drug_id = ANY(%s::uuid[])
                """,
                (cd_ids,),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )
            drug_interactions = self._q(
                f"""
                SELECT
                    di.clinical_drug_id::text AS clinical_drug_id,
                    di.interacting_ingredient_id::text AS interacting_ingredient_id,
                    di.interacting_clinical_drug_id::text AS interacting_clinical_drug_id,
                    di.interacting_drug_name, di.severity, di.effect, di.advice, s.source_code
                FROM {self.g}.clinical_drug_interactions di
                JOIN {self.g}.sources s ON s.source_id = di.source_id
                WHERE di.clinical_drug_id = ANY(%s::uuid[])
                """,
                (cd_ids,),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )

        ingredient_safety_advice: list[dict[str, Any]] = []
        if all_ing_ids:
            ingredient_safety_advice = self._q(
                f"""
                SELECT
                    isa.ingredient_id::text AS ingredient_id,
                    ing.ingredient_name,
                    isa.safety_type, isa.status, isa.description, s.source_code
                FROM {self.g}.ingredient_safety_advice isa
                JOIN {self.g}.ingredients ing ON ing.ingredient_id = isa.ingredient_id
                JOIN {self.g}.sources s ON s.source_id = isa.source_id
                WHERE isa.ingredient_id = ANY(%s::uuid[])
                """,
                (all_ing_ids,),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )

        formulary_readiness: list[dict[str, Any]] = []
        resolved_pids = sorted({r["presentation_id"] for r in resolved_drugs if r.get("presentation_id")})
        if resolved_pids or cd_ids:
            formulary_readiness = self._q(
                f"""
                SELECT
                    hf.formulary_id::text AS formulary_id,
                    hf.presentation_id::text AS presentation_id,
                    hf.clinical_drug_id::text AS clinical_drug_id,
                    hf.local_drug_code,
                    hf.local_name,
                    hf.formulary_status,
                    hps.mrp,
                    hps.stock_qty,
                    hps.availability_status
                FROM {self.g}.hospital_formulary hf
                LEFT JOIN {self.g}.hospital_pricing_stock hps
                  ON hps.tenant_id = hf.tenant_id AND hps.formulary_id = hf.formulary_id
                WHERE hf.tenant_id = {self.g}.fn_current_tenant_id()
                  AND hf.is_active = TRUE
                  AND (hf.presentation_id = ANY(%s::uuid[]) OR hf.clinical_drug_id = ANY(%s::uuid[]))
                """,
                (resolved_pids or [], cd_ids or []),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )

        return {
            "resolved_drugs": resolved_drugs,
            "drug_ingredients": drug_ingredients,
            "direct_ingredients": direct_ingredients,
            "ingredient_interactions": ing_interactions,
            "ingredient_safety_advice": ingredient_safety_advice,
            "safety_advice": safety_advice,
            "food_interactions": food_interactions,
            "drug_interactions": drug_interactions,
            "formulary_readiness": formulary_readiness,
        }

    def get_ingredient_interactions(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        ingredient_a: str,
        ingredient_b: str | None,
        limit: int,
        offset: int,
    ) -> dict[str, Any]:
        def _resolve_ing(ident: str) -> str:
            u = parse_uuid_or_none(ident)
            if u is not None:
                active_id, _ = self._follow_merge_chain(
                    tenant_id=tenant_id,
                    user_subject=user_subject,
                    table="ingredients",
                    id_col="ingredient_id",
                    target_id=u,
                )
                return active_id
            res = self._q(
                f"SELECT ingredient_id::text AS id FROM {self.g}.ingredients "
                f"WHERE status IN ('active', 'merged') AND (LOWER(ingredient_slug) = LOWER(%s) OR LOWER(ingredient_name) = LOWER(%s)) "
                f"ORDER BY (status = 'active') DESC LIMIT 1",
                (ident, ident),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )
            if not res:
                raise NotFoundError(f"Ingredient '{ident}' not found.")
            active_id, _ = self._follow_merge_chain(
                tenant_id=tenant_id,
                user_subject=user_subject,
                table="ingredients",
                id_col="ingredient_id",
                target_id=res[0]["id"],
            )
            return active_id

        id_a = _resolve_ing(ingredient_a)
        if ingredient_b:
            id_b = _resolve_ing(ingredient_b)
            where_sql = "(ii.ingredient_a_id = LEAST(%s::uuid, %s::uuid) AND ii.ingredient_b_id = GREATEST(%s::uuid, %s::uuid))"
            params: list[Any] = [id_a, id_b, id_a, id_b, limit + 1, offset]
        else:
            where_sql = "(ii.ingredient_a_id = %s::uuid OR ii.ingredient_b_id = %s::uuid)"
            params = [id_a, id_a, limit + 1, offset]

        rows = self._q(
            f"""
            SELECT
                ii.interaction_id,
                ii.ingredient_a_id, ia.ingredient_name AS ingredient_a_name,
                ii.ingredient_b_id, ib.ingredient_name AS ingredient_b_name,
                ii.severity, ii.effect, ii.advice, s.source_code
            FROM {self.g}.ingredient_interactions ii
            JOIN {self.g}.ingredients ia ON ia.ingredient_id = ii.ingredient_a_id
            JOIN {self.g}.ingredients ib ON ib.ingredient_id = ii.ingredient_b_id
            JOIN {self.g}.sources s ON s.source_id = ii.source_id
            WHERE {where_sql}
            ORDER BY ii.severity ASC NULLS LAST, ia.ingredient_name ASC
            LIMIT %s OFFSET %s
            """,
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {"items": rows[:limit], "limit": limit, "offset": offset, "has_more": len(rows) > limit}

    def search_drug_interactions(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        drug: str | None,
        severity: str | None,
        limit: int,
        offset: int,
    ) -> dict[str, Any]:
        filters: list[str] = []
        params: list[Any] = []
        if drug:
            filters.append("cdi.interacting_drug_name ILIKE %s ESCAPE '\\'")
            params.append(f"%{escape_like(drug)}%")
        if severity:
            filters.append("LOWER(COALESCE(cdi.severity, '')) = LOWER(%s)")
            params.append(severity)
        where_sql = f"WHERE {' AND '.join(filters)}" if filters else ""
        params.extend([limit + 1, offset])
        rows = self._q(
            f"""
            SELECT
                cd.clinical_drug_id, cd.canonical_name, cdi.drug_interaction_id,
                cdi.interacting_drug_name, cdi.severity, cdi.route, cdi.effect, cdi.advice,
                s.source_code
            FROM {self.g}.clinical_drug_interactions cdi
            JOIN {self.g}.clinical_drugs cd ON cd.clinical_drug_id = cdi.clinical_drug_id
            JOIN {self.g}.sources s ON s.source_id = cdi.source_id
            {where_sql}
            ORDER BY cd.canonical_name ASC, cdi.interaction_order ASC
            LIMIT %s OFFSET %s
            """,
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {"items": rows[:limit], "limit": limit, "offset": offset, "has_more": len(rows) > limit}

    def search_safety_interactions(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        interaction_type: str | None,
        status: str | None,
        limit: int,
        offset: int,
    ) -> dict[str, Any]:
        filters: list[str] = ["sa.is_current = TRUE"]
        params: list[Any] = []
        if interaction_type:
            filters.append("LOWER(sa.interaction_type) = LOWER(%s)")
            params.append(interaction_type)
        if status:
            filters.append("UPPER(COALESCE(sa.status, '')) = UPPER(%s)")
            params.append(status)
        params.extend([limit + 1, offset])
        rows = self._q(
            f"""
            SELECT
                cd.clinical_drug_id, cd.canonical_name, sa.safety_id,
                sa.interaction_type, sa.status, sa.description, s.source_code
            FROM {self.g}.clinical_drug_safety_advice sa
            JOIN {self.g}.clinical_drugs cd ON cd.clinical_drug_id = sa.clinical_drug_id
            JOIN {self.g}.sources s ON s.source_id = sa.source_id
            WHERE {' AND '.join(filters)}
            ORDER BY cd.canonical_name ASC, sa.interaction_type ASC
            LIMIT %s OFFSET %s
            """,
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {"items": rows[:limit], "limit": limit, "offset": offset, "has_more": len(rows) > limit}

