"""Ranked search, unmapped hospital formulary fallback, and incremental updates."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
import re
from typing import Any, Literal, Sequence

from pharma_core.errors import NotFoundError
from pharma_core.normalization import (
    escape_like,
    mass_unit_factor_to_mg,
    normalize_strength_unit,
    parse_search_query,
    parse_uuid_or_none,
)


def _format_decimal_plain(val: Decimal) -> str:
    norm = val.normalize()
    s = format(norm, "f")
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return s or "0"


def _strength_mg_text_regex(s_mg: Decimal) -> str:
    """Build a POSIX case-insensitive regex matching equivalent mg/g/mcg strengths in drug text."""
    mg_str = re.escape(_format_decimal_plain(s_mg))
    alts = [rf"{mg_str}(?:\.0+)?\s*(?:mg|milligrams?)"]
    if s_mg >= Decimal("1000") or (s_mg % Decimal("100")) == 0:
        g_str = re.escape(_format_decimal_plain(s_mg / Decimal("1000")))
        alts.append(rf"{g_str}(?:\.0+)?\s*(?:g|gms?|grams?)")
    if Decimal("0") < s_mg < Decimal("1"):
        mcg_str = re.escape(_format_decimal_plain(s_mg * Decimal("1000")))
        alts.append(rf"{mcg_str}(?:\.0+)?\s*(?:mcg|ug|µg|μg)")
    return rf"(^|[^0-9.])(?:{'|'.join(alts)})(?:$|[^a-z])"


def _normalize_sources(sources: Sequence[str] | None) -> list[str]:
    if not sources:
        return []
    out: list[str] = []
    for raw in sources:
        s = str(raw or "").strip().lower()
        if s and s != "all" and s not in out:
            out.append(s)
    return out


class SearchQueriesMixin:
    """Search and incremental catalog query methods."""

    def search_medicines(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        q: str | None,
        dosage_form: str | None,
        availability_status: str | None,
        prescription_required: bool | None,
        sources: Sequence[str] | None = None,
        fuzzy_threshold: float = 0.22,
        show_unverified_crosswalks: bool = False,
        limit: int = 10,
        offset: int = 0,
        decoded_cursor: tuple[str, str] | None = None,
    ) -> dict[str, Any]:
        """Ranked exact + alias + hospital-alias + pg_trgm fuzzy search with selective source filters."""
        parsed = parse_search_query(q)
        filters: list[str] = []
        params: list[Any] = []

        # Score expression defaults when q is omitted
        score_sql = "1.0::float8"
        reason_sql = "'browse'::text"
        score_params: list[Any] = []

        src_clause, src_params = self._build_source_scope_clause(sources, alias="am")
        if src_clause:
            filters.append(src_clause)
            params.extend(src_params)

        if dosage_form:
            filters.append("LOWER(COALESCE(am.dosage_form, '')) = LOWER(%s)")
            params.append(dosage_form)

        if availability_status:
            filters.append(
                "(LOWER(COALESCE(am.availability_status, '')) = LOWER(%s) "
                "OR LOWER(COALESCE(am.hospital_availability_status, '')) = LOWER(%s))"
            )
            params.extend([availability_status, availability_status])

        if prescription_required is not None:
            filters.append("am.prescription_required = %s")
            params.append(prescription_required)

        req_strengths = list(parsed.strengths_mg) if parsed.strengths_mg else ([parsed.strength_mg] if parsed.strength_mg is not None else [])
        for s_mg in req_strengths:
            strength_rx = _strength_mg_text_regex(s_mg)
            filters.append(
                f"""(
                    EXISTS (
                        SELECT 1 FROM {self.g}.clinical_drug_ingredients cdi_s
                        WHERE cdi_s.clinical_drug_id = am.clinical_drug_id
                          AND cdi_s.strength_mg IS NOT NULL
                          AND ABS(cdi_s.strength_mg - %s) <= GREATEST(0.01, %s * 0.01)
                    )
                    OR (
                        NOT EXISTS (
                            SELECT 1 FROM {self.g}.clinical_drug_ingredients cdi_has
                            WHERE cdi_has.clinical_drug_id = am.clinical_drug_id
                              AND cdi_has.strength_mg IS NOT NULL
                        )
                        AND (
                            COALESCE(am.presentation_name, '')
                            || ' ' || COALESCE(am.canonical_name, '')
                            || ' ' || COALESCE(am.salt_composition_display, '')
                            || ' ' || COALESCE(am.hospital_local_name, '')
                        ) ~* %s
                    )
                )"""
            )
            params.extend([s_mg, s_mg, strength_rx])
        if len(req_strengths) >= 2:
            filters.append(
                f"""(
                    EXISTS (
                        SELECT 1 FROM {self.g}.clinical_drugs cd_cnt
                        WHERE cd_cnt.clinical_drug_id = am.clinical_drug_id
                          AND cd_cnt.ingredient_count >= %s
                    )
                    OR NOT EXISTS (
                        SELECT 1 FROM {self.g}.clinical_drug_ingredients cdi_has2
                        WHERE cdi_has2.clinical_drug_id = am.clinical_drug_id
                          AND cdi_has2.strength_mg IS NOT NULL
                    )
                )"""
            )
            params.append(len(req_strengths))

        if parsed.clean_text:
            clean_pat = f"%{escape_like(parsed.clean_text)}%"
            name_pat = f"%{escape_like(parsed.name_text)}%"
            name_lower = parsed.name_text.lower()
            clean_lower = parsed.clean_text.lower()

            token_and_sql = "FALSE"
            token_and_params: list[Any] = []
            if len(parsed.tokens) >= 2:
                per_tok = [
                    "(am.presentation_name || ' ' || am.canonical_name || ' ' || COALESCE(am.salt_composition_display, '')) ILIKE %s ESCAPE '\\'"
                    for _ in parsed.tokens
                ]
                token_and_sql = f"({' AND '.join(per_tok)})"
                token_and_params = [f"%{escape_like(tok)}%" for tok in parsed.tokens]

            alias_exists = f"""EXISTS (
                SELECT 1 FROM {self.g}.entity_aliases ea
                WHERE {self._entity_alias_predicate('ea', 'am')}
                  AND (ea.alias_text ILIKE %s ESCAPE '\\' OR similarity(LOWER(ea.alias_text), %s) >= %s)
            )"""
            hosp_alias_exists = f"""EXISTS (
                SELECT 1 FROM {self.g}.hospital_aliases ha
                WHERE {self._hospital_alias_predicate('ha', 'am')}
                  AND (ha.alias_text ILIKE %s ESCAPE '\\' OR similarity(LOWER(ha.alias_text), %s) >= %s)
            )"""

            sctid_match = (
                "(am.abdm_generic_sctid = %s OR am.abdm_brand_sctid = %s)" if parsed.is_numeric_sctid else "FALSE"
            )
            filters.append(
                f"""(
                    {sctid_match}
                    OR COALESCE(am.gtin_ean, '') = %s
                    OR LOWER(COALESCE(am.hospital_local_drug_code, '')) = %s
                    OR am.presentation_name ILIKE %s ESCAPE '\\'
                    OR am.canonical_name ILIKE %s ESCAPE '\\'
                    OR COALESCE(am.brand_drug_name, '') ILIKE %s ESCAPE '\\'
                    OR COALESCE(am.salt_composition_display, '') ILIKE %s ESCAPE '\\'
                    OR COALESCE(am.hospital_local_name, '') ILIKE %s ESCAPE '\\'
                    OR {token_and_sql}
                    OR similarity(LOWER(am.presentation_name), %s) >= %s
                    OR similarity(LOWER(am.canonical_name), %s) >= %s
                    OR similarity(LOWER(COALESCE(am.brand_drug_name, '')), %s) >= %s
                    OR similarity(LOWER(COALESCE(am.hospital_local_name, '')), %s) >= %s
                    OR word_similarity(%s, LOWER(am.presentation_name)) >= %s
                    OR word_similarity(%s, LOWER(am.canonical_name)) >= %s
                    OR word_similarity(%s, LOWER(COALESCE(am.hospital_local_name, ''))) >= %s
                    OR {alias_exists}
                    OR {hosp_alias_exists}
                )"""
            )
            if parsed.is_numeric_sctid:
                params.extend([parsed.clean_text, parsed.clean_text])
            params.extend(
                [
                    parsed.clean_text,
                    clean_lower,
                    clean_pat,
                    name_pat,
                    name_pat,
                    name_pat,
                    clean_pat,
                ]
            )
            params.extend(token_and_params)
            ws_thresh = max(fuzzy_threshold, 0.35)
            params.extend(
                [
                    name_lower,
                    fuzzy_threshold,
                    name_lower,
                    fuzzy_threshold,
                    name_lower,
                    fuzzy_threshold,
                    name_lower,
                    fuzzy_threshold,
                    name_lower,
                    ws_thresh,
                    name_lower,
                    ws_thresh,
                    name_lower,
                    ws_thresh,
                    name_pat,
                    name_lower,
                    fuzzy_threshold,
                    name_pat,
                    name_lower,
                    fuzzy_threshold,
                ]
            )

            form_boost_sql = (
                " + CASE WHEN LOWER(COALESCE(am.dosage_form, '')) LIKE %s ESCAPE '\\' THEN 0.04 ELSE 0.0 END"
                if (parsed.dosage_form_hint and not dosage_form)
                else ""
            )
            score_sql = f"""(GREATEST(
                CASE WHEN LOWER(COALESCE(am.hospital_local_drug_code, '')) = %s THEN 1.00 ELSE 0.0 END,
                CASE WHEN COALESCE(am.gtin_ean, '') = %s THEN 1.00 ELSE 0.0 END,
                CASE WHEN COALESCE(am.abdm_generic_sctid, '') = %s OR COALESCE(am.abdm_brand_sctid, '') = %s THEN 1.00 ELSE 0.0 END,
                CASE WHEN LOWER(am.presentation_name) = %s OR LOWER(COALESCE(am.brand_drug_name, '')) = %s THEN 0.98 ELSE 0.0 END,
                CASE WHEN LOWER(am.canonical_name) = %s THEN 0.96 ELSE 0.0 END,
                CASE WHEN EXISTS (
                    SELECT 1 FROM {self.g}.hospital_aliases ha2
                    WHERE {self._hospital_alias_predicate('ha2', 'am')}
                      AND ha2.alias_text ILIKE %s ESCAPE '\\'
                ) THEN 0.94 ELSE 0.0 END,
                CASE WHEN EXISTS (
                    SELECT 1 FROM {self.g}.entity_aliases ea2
                    WHERE {self._entity_alias_predicate('ea2', 'am')}
                      AND ea2.alias_text ILIKE %s ESCAPE '\\'
                ) THEN 0.92 ELSE 0.0 END,
                similarity(LOWER(am.presentation_name), %s),
                similarity(LOWER(am.canonical_name), %s),
                similarity(LOWER(COALESCE(am.brand_drug_name, '')), %s),
                similarity(LOWER(COALESCE(am.hospital_local_name, '')), %s),
                word_similarity(%s, LOWER(am.presentation_name)) * 0.90,
                word_similarity(%s, LOWER(am.canonical_name)) * 0.88,
                word_similarity(%s, LOWER(COALESCE(am.hospital_local_name, ''))) * 0.90
            ){form_boost_sql})::float8"""
            score_params.extend(
                [
                    clean_lower,
                    parsed.clean_text,
                    clean_lower,
                    clean_lower,
                    clean_lower,
                    name_lower,
                    name_lower,
                    name_pat,
                    name_pat,
                    name_lower,
                    name_lower,
                    name_lower,
                    name_lower,
                    name_lower,
                    name_lower,
                    name_lower,
                ]
            )
            if parsed.dosage_form_hint and not dosage_form:
                score_params.append(f"%{escape_like(parsed.dosage_form_hint)}%")

            reason_sql = f"""CASE
                WHEN COALESCE(am.gtin_ean, '') = %s THEN 'exact_gtin'
                WHEN COALESCE(am.abdm_generic_sctid, '') = %s OR COALESCE(am.abdm_brand_sctid, '') = %s THEN 'exact_sctid'
                WHEN LOWER(COALESCE(am.hospital_local_drug_code, '')) = %s THEN 'hospital_code'
                WHEN LOWER(am.presentation_name) = %s OR LOWER(COALESCE(am.brand_drug_name, '')) = %s OR LOWER(am.canonical_name) = %s THEN 'exact_name'
                WHEN EXISTS (
                    SELECT 1 FROM {self.g}.hospital_aliases ha3
                    WHERE {self._hospital_alias_predicate('ha3', 'am')}
                      AND (ha3.alias_text ILIKE %s ESCAPE '\\' OR similarity(LOWER(ha3.alias_text), %s) >= %s)
                ) THEN 'hospital_alias'
                WHEN EXISTS (
                    SELECT 1 FROM {self.g}.entity_aliases ea3
                    WHERE {self._entity_alias_predicate('ea3', 'am')}
                      AND (ea3.alias_text ILIKE %s ESCAPE '\\' OR similarity(LOWER(ea3.alias_text), %s) >= %s)
                ) THEN 'entity_alias'
                ELSE 'fuzzy_trigram'
            END"""
            score_params.extend(
                [
                    parsed.clean_text,
                    clean_lower,
                    clean_lower,
                    clean_lower,
                    clean_lower,
                    name_lower,
                    name_lower,
                    name_pat,
                    name_lower,
                    fuzzy_threshold,
                    name_pat,
                    name_lower,
                    fuzzy_threshold,
                ]
            )

        cw_allowed_statuses = (
            "('auto_approved','approved','pending_review')"
            if show_unverified_crosswalks
            else "('auto_approved','approved')"
        )

        using_cursor = decoded_cursor is not None
        if decoded_cursor is not None:
            c_name, c_id = decoded_cursor
            filters.append("(am.presentation_name, am.presentation_id::text) > (%s, %s)")
            params.extend([c_name, c_id])

        deterministic_order = using_cursor or not parsed.clean_text
        where_sql = f"WHERE {' AND '.join(filters)}" if filters else ""
        order_sql = (
            "ORDER BY am.presentation_name ASC, am.presentation_id ASC"
            if deterministic_order
            else "ORDER BY match_score DESC, (am.hospital_formulary_id IS NOT NULL) DESC, am.presentation_name ASC, am.presentation_id ASC"
        )
        all_params = score_params + params + [limit + 1]
        offset_sql = "" if using_cursor else " OFFSET %s"
        if not using_cursor:
            all_params.append(offset)

        # Two-stage candidate pre-filter + lightweight ranking before api_medicines hydration:
        # 1. Materialize bounded <=500 candidate UUIDs via fn_search_candidate_presentations(...)
        #    (or keyset-ordered presentations slice when browsing without filters).
        # 2. Score/filter/LIMIT on lightweight base tables driven by p.presentation_id = ANY(%s::uuid[])
        #    so Postgres uses presentations_pkey and never scans 400k rows or 8 JSONB LATERALs.
        # 3. Hydrate ONLY the winning <= limit rows from api_medicines + canonical_crosswalk.
        cand_ids: list[str] | None = None
        if parsed.clean_text:
            longest_tok = max(parsed.tokens, key=len) if parsed.tokens else parsed.name_text
            tok_pat = f"%{escape_like(longest_tok)}%"
            cand_rows = self._q(
                f"SELECT presentation_id::text AS pid "
                f"FROM {self.g}.fn_search_candidate_presentations(%s::text, %s::text, %s::text, %s::text, %s::text, %s::boolean) AS presentation_id",
                (
                    parsed.clean_text,
                    clean_lower,
                    clean_pat,
                    tok_pat,
                    longest_tok,
                    bool(parsed.is_numeric_sctid),
                ),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )
            cand_ids = list(dict.fromkeys(str(r["pid"]) for r in cand_rows if r.get("pid")))
        elif not dosage_form and not availability_status and prescription_required is None and not sources:
            cursor_cand_sql = "AND (p.presentation_name, p.presentation_id::text) > (%s, %s)" if decoded_cursor else ""
            browse_params: list[Any] = ([decoded_cursor[0], decoded_cursor[1]] if decoded_cursor else []) + [limit + offset + 5]
            cand_rows = self._q(
                f"SELECT p.presentation_id::text AS pid "
                f"FROM {self.g}.presentations p "
                f"WHERE p.status = 'active' {cursor_cand_sql} "
                f"ORDER BY p.presentation_name ASC, p.presentation_id ASC LIMIT %s",
                browse_params,
                tenant_id=tenant_id,
                user_subject=user_subject,
            )
            cand_ids = list(dict.fromkeys(str(r["pid"]) for r in cand_rows if r.get("pid")))

        rows: list[dict[str, Any]] = []
        if cand_ids is None or cand_ids:
            cand_filter_sql = "AND p.presentation_id = ANY(%s::uuid[])" if cand_ids is not None else ""
            light_params: list[Any] = [cand_ids] if cand_ids is not None else []
            ranked_rows = self._q(
                f"""
                WITH light_am AS (
                    SELECT
                        p.presentation_id,
                        p.presentation_name,
                        p.gtin_ean,
                        p.prescription_required,
                        p.clinical_drug_id,
                        p.branded_drug_id,
                        cd.abdm_generic_sctid::TEXT AS abdm_generic_sctid,
                        cd.canonical_name,
                        cd.salt_composition_display,
                        cd.release_characteristic,
                        df.name AS dosage_form,
                        bd.abdm_brand_sctid::TEXT AS abdm_brand_sctid,
                        bd.brand_drug_name,
                        so.offer_id,
                        s.source_code,
                        so.availability_status,
                        hf.formulary_id AS hospital_formulary_id,
                        hf.local_drug_code AS hospital_local_drug_code,
                        hf.local_name AS hospital_local_name,
                        hps.availability_status AS hospital_availability_status
                    FROM {self.g}.presentations p
                    JOIN {self.g}.clinical_drugs cd ON cd.clinical_drug_id = p.clinical_drug_id
                    LEFT JOIN {self.g}.dose_forms df ON df.dose_form_id = cd.dose_form_id
                    LEFT JOIN {self.g}.branded_drugs bd ON bd.branded_drug_id = p.branded_drug_id
                    LEFT JOIN {self.g}.source_offers so
                        ON so.presentation_id = p.presentation_id
                       AND so.verification_status <> 'rejected'
                       AND {self.g}.fn_can_access_source(so.source_id, so.data_classification)
                       AND (so.fresh_until IS NULL OR so.fresh_until > NOW())
                       AND EXISTS (
                           SELECT 1
                           FROM {self.g}.source_medicine_records smr
                           WHERE smr.source_record_uuid = so.source_record_uuid
                             AND smr.record_status = 'active'
                       )
                    LEFT JOIN {self.g}.sources s ON s.source_id = so.source_id
                    LEFT JOIN {self.g}.hospital_formulary hf
                        ON hf.tenant_id = {self.g}.fn_current_tenant_id()
                       AND hf.presentation_id = p.presentation_id
                       AND hf.is_active = TRUE
                    LEFT JOIN {self.g}.hospital_pricing_stock hps
                        ON hps.tenant_id = hf.tenant_id
                       AND hps.formulary_id = hf.formulary_id
                    WHERE {self.g}.fn_has_active_tenant_session()
                      AND cd.status = 'active'
                      AND p.status = 'active'
                      {cand_filter_sql}
                )
                SELECT
                    am.presentation_id,
                    am.offer_id,
                    am.presentation_name,
                    am.hospital_formulary_id,
                    ({score_sql}) AS match_score,
                    ({reason_sql}) AS match_reason
                FROM light_am am
                {where_sql}
                {order_sql}
                LIMIT %s{offset_sql}
                """,
                light_params + all_params,
                tenant_id=tenant_id,
                user_subject=user_subject,
            )

            has_more = len(ranked_rows) > limit
            winners = ranked_rows[:limit]
            if winners:
                win_pids = list(dict.fromkeys(str(w["presentation_id"]) for w in winners))
                hydrated = self._q(
                    f"""
                    SELECT
                        am.presentation_id, am.presentation_name, am.clinical_drug_id,
                        am.abdm_generic_sctid, am.canonical_name, am.salt_composition_display,
                        am.dosage_form, am.release_characteristic, am.branded_drug_id,
                        am.abdm_brand_sctid, am.brand_drug_name, am.manufacturer_name,
                        am.pack_quantity, am.pack_unit, am.packaging_type, am.prescription_required,
                        am.offer_id, am.legacy_medicine_id, am.source_code, am.mrp, am.price_per_unit,
                        am.price_currency, am.availability_status, am.fresh_until,
                        am.last_verified_at, am.verification_status,
                        am.snomed_edition, am.snomed_release_version, am.snomed_effective_time, am.snomed_is_active,
                        am.hospital_formulary_id, am.hospital_local_drug_code, am.hospital_mrp,
                        am.hospital_stock_qty, am.hospital_availability_status,
                        cw.confidence_score AS crosswalk_confidence,
                        cw.verification_status AS crosswalk_verification_status,
                        cw.match_method AS crosswalk_match_method
                    FROM {self.g}.api_medicines am
                    LEFT JOIN LATERAL (
                        SELECT cc.confidence_score, cc.verification_status, cc.match_method
                        FROM {self.g}.canonical_crosswalk cc
                        WHERE cc.mapping_validity_status = 'current'
                          AND cc.verification_status IN {cw_allowed_statuses}
                          AND (cc.presentation_id = am.presentation_id OR cc.clinical_drug_id = am.clinical_drug_id)
                        ORDER BY cc.confidence_score DESC
                        LIMIT 1
                    ) cw ON TRUE
                    WHERE am.presentation_id = ANY(%s::uuid[])
                    """,
                    (win_pids,),
                    tenant_id=tenant_id,
                    user_subject=user_subject,
                )
                by_pair: dict[tuple[str, str | None], dict[str, Any]] = {}
                by_pid: dict[str, dict[str, Any]] = {}
                for hr in hydrated:
                    pid_s = str(hr["presentation_id"])
                    oid_s = str(hr["offer_id"]) if hr.get("offer_id") is not None else None
                    by_pair[(pid_s, oid_s)] = hr
                    by_pid.setdefault(pid_s, hr)
                for w in winners:
                    pid_s = str(w["presentation_id"])
                    oid_s = str(w["offer_id"]) if w.get("offer_id") is not None else None
                    item = dict(by_pair.get((pid_s, oid_s)) or by_pid.get(pid_s) or {})
                    if item:
                        item["match_score"] = w["match_score"]
                        item["match_reason"] = w["match_reason"]
                        rows.append(item)
        else:
            has_more = False

        items = rows[:limit]

        # Surface hospital-local unmapped formulary entries (presentation_id IS NULL) when hospital scope is requested
        # and no keyset cursor is active (or when a hospital_formulary entry has clinical_drug_id with no presentations).
        norm_sources = _normalize_sources(sources)
        if not using_cursor and ("hospital" in norm_sources) and (len(items) < limit):
            remaining = limit - len(items)
            local_rows = self._search_unmapped_hospital_formulary(
                tenant_id=tenant_id,
                user_subject=user_subject,
                q=parsed.clean_text if parsed.clean_text else None,
                dosage_form=dosage_form,
                availability_status=availability_status,
                fuzzy_threshold=fuzzy_threshold,
                limit=remaining + 1,
                offset=offset if not items else 0,
            )
            if len(local_rows) > remaining:
                has_more = True
            items.extend(local_rows[:remaining])

        next_cursor = None
        if has_more and items and deterministic_order and items[-1].get("presentation_id") is not None:
            last = items[-1]
            next_cursor = (str(last["presentation_name"] or ""), str(last["presentation_id"]))
        return {
            "items": items,
            "parsed_query": {
                "name_text": parsed.name_text,
                "strength_mg": parsed.strength_mg,
                "dosage_form_hint": parsed.dosage_form_hint,
            }
            if parsed.clean_text
            else None,
            "limit": limit,
            "offset": 0 if using_cursor else offset,
            "has_more": has_more,
            "next_cursor_parts": next_cursor,
        }

    def _search_unmapped_hospital_formulary(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        q: str | None,
        dosage_form: str | None,
        availability_status: str | None,
        fuzzy_threshold: float,
        limit: int,
        offset: int,
    ) -> list[dict[str, Any]]:
        """Return active hospital_formulary rows lacking an active presentation join."""
        filters: list[str] = [
            f"hf.tenant_id = {self.g}.fn_current_tenant_id()",
            "hf.is_active = TRUE",
            "hf.presentation_id IS NULL",
            f"(hf.clinical_drug_id IS NULL OR NOT EXISTS (SELECT 1 FROM {self.g}.presentations p_chk WHERE p_chk.clinical_drug_id = hf.clinical_drug_id AND p_chk.status = 'active'))",
        ]
        params: list[Any] = []
        if dosage_form:
            filters.append("LOWER(COALESCE(df.name, '')) = LOWER(%s)")
            params.append(dosage_form)
        if availability_status:
            filters.append("LOWER(COALESCE(hps.availability_status, '')) = LOWER(%s)")
            params.append(availability_status)
        if q:
            pat = f"%{escape_like(q)}%"
            low = q.lower()
            filters.append(
                f"""(
                    LOWER(hf.local_drug_code) = %s
                    OR hf.local_name ILIKE %s ESCAPE '\\'
                    OR COALESCE(cd.canonical_name, '') ILIKE %s ESCAPE '\\'
                    OR similarity(LOWER(hf.local_name), %s) >= %s
                    OR EXISTS (
                        SELECT 1 FROM {self.g}.hospital_aliases ha_u
                        WHERE ha_u.tenant_id = hf.tenant_id
                          AND ha_u.formulary_id = hf.formulary_id
                          AND (ha_u.alias_text ILIKE %s ESCAPE '\\' OR similarity(LOWER(ha_u.alias_text), %s) >= %s)
                    )
                )"""
            )
            params.extend([low, pat, pat, low, fuzzy_threshold, pat, low, fuzzy_threshold])
        params.extend([limit, offset])
        return self._q(
            f"""
            SELECT
                NULL::uuid AS presentation_id,
                hf.local_name AS presentation_name,
                hf.clinical_drug_id,
                cd.abdm_generic_sctid::TEXT AS abdm_generic_sctid,
                COALESCE(cd.canonical_name, hf.local_name) AS canonical_name,
                cd.salt_composition_display,
                df.name AS dosage_form,
                cd.release_characteristic,
                hf.branded_drug_id,
                bd.abdm_brand_sctid::TEXT AS abdm_brand_sctid,
                bd.brand_drug_name,
                NULL::text AS manufacturer_name,
                NULL::numeric AS pack_quantity,
                NULL::text AS pack_unit,
                NULL::text AS packaging_type,
                NULL::boolean AS prescription_required,
                NULL::uuid AS offer_id,
                NULL::text AS legacy_medicine_id,
                'hospital'::text AS source_code,
                NULL::numeric AS mrp,
                NULL::numeric AS price_per_unit,
                'INR'::text AS price_currency,
                hps.availability_status AS availability_status,
                NULL::timestamptz AS fresh_until,
                hps.updated_at AS last_verified_at,
                'verified'::text AS verification_status,
                cd.snomed_edition,
                cd.snomed_release_version,
                cd.snomed_effective_time,
                cd.snomed_is_active,
                hf.formulary_id AS hospital_formulary_id,
                hf.local_drug_code AS hospital_local_drug_code,
                hps.mrp AS hospital_mrp,
                hps.stock_qty AS hospital_stock_qty,
                hps.availability_status AS hospital_availability_status,
                0.95::float8 AS match_score,
                'hospital_local_formulary'::text AS match_reason,
                NULL::numeric AS crosswalk_confidence,
                NULL::text AS crosswalk_verification_status,
                NULL::text AS crosswalk_match_method
            FROM {self.g}.hospital_formulary hf
            LEFT JOIN {self.g}.hospital_pricing_stock hps
              ON hps.tenant_id = hf.tenant_id AND hps.formulary_id = hf.formulary_id
            LEFT JOIN {self.g}.clinical_drugs cd ON cd.clinical_drug_id = hf.clinical_drug_id
            LEFT JOIN {self.g}.dose_forms df ON df.dose_form_id = cd.dose_form_id
            LEFT JOIN {self.g}.branded_drugs bd ON bd.branded_drug_id = hf.branded_drug_id
            WHERE {' AND '.join(filters)}
            ORDER BY hf.local_name ASC, hf.formulary_id ASC
            LIMIT %s OFFSET %s
            """,
            params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )

    def list_updated_medicines(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        since: datetime,
        limit: int,
        offset: int,
    ) -> dict[str, Any]:
        rows = self._q(
            f"""
            SELECT
                p.presentation_id, p.presentation_name, p.clinical_drug_id,
                cd.canonical_name, cd.salt_composition_display,
                so.offer_id, so.legacy_medicine_id, s.source_code,
                so.mrp, so.price_per_unit, so.availability_status,
                so.fresh_until, GREATEST(p.updated_at, COALESCE(so.updated_at, p.updated_at)) AS updated_at
            FROM {self.g}.presentations p
            JOIN {self.g}.clinical_drugs cd ON cd.clinical_drug_id = p.clinical_drug_id
            LEFT JOIN {self.g}.source_offers so
              ON so.presentation_id = p.presentation_id
             AND {self.g}.fn_can_access_source(so.source_id, so.data_classification)
            LEFT JOIN {self.g}.sources s ON s.source_id = so.source_id
            WHERE p.status = 'active'
              AND GREATEST(p.updated_at, COALESCE(so.updated_at, p.updated_at)) >= %s
            ORDER BY updated_at ASC, p.presentation_id ASC
            LIMIT %s OFFSET %s
            """,
            (since, limit + 1, offset),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return {"items": rows[:limit], "limit": limit, "offset": offset, "has_more": len(rows) > limit}

    def _enrich_hospital_formulary_fallback(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        row: dict[str, Any],
    ) -> dict[str, Any]:
        """Populate hospital formulary pricing/stock from clinical_drug_id mapping when presentation link is NULL."""
        if row.get("hospital_formulary_id") is not None or not row.get("clinical_drug_id"):
            return row
        fb = self._q(
            f"""
            SELECT
                hf.formulary_id AS hospital_formulary_id,
                hf.local_drug_code AS hospital_local_drug_code,
                hf.local_name AS hospital_local_name,
                hps.mrp AS hospital_mrp,
                hps.stock_qty AS hospital_stock_qty,
                hps.availability_status AS hospital_availability_status
            FROM {self.g}.hospital_formulary hf
            LEFT JOIN {self.g}.hospital_pricing_stock hps
              ON hps.tenant_id = hf.tenant_id AND hps.formulary_id = hf.formulary_id
            WHERE hf.tenant_id = {self.g}.fn_current_tenant_id()
              AND hf.is_active = TRUE
              AND hf.presentation_id IS NULL
              AND hf.clinical_drug_id = %s::uuid
            ORDER BY (hps.stock_qty IS NOT NULL) DESC, hf.updated_at DESC
            LIMIT 1
            """,
            (str(row["clinical_drug_id"]),),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        if fb:
            row.update(fb[0])
            row["hospital_mapping_level"] = "clinical_drug"
        return row

