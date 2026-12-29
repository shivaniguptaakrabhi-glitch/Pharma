"""PostgreSQL v2 repository supporting selective source filters, ranked pg_trgm/alias search, composition matching, tiered candidates, nomenclature crosswalks, and regimen data."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Any, Literal, Protocol, Sequence

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from pharma_core.catalog_queries import CatalogQueriesMixin
from pharma_core.provenance_queries import ProvenanceQueriesMixin
from pharma_core.context import assert_safe_identifier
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
    "images",
]

V2_EXPECTED_VIEWS: tuple[str, ...] = (
    "v_unified_medicines",
    "api_medicines",
    "v_composition_candidates",
)


class Queryable(Protocol):
    """Minimal synchronous DB interface supporting tenant-scoped RLS transactions."""

    def query(
        self,
        sql: str,
        params: Sequence[Any] = (),
        *,
        tenant_id: str | None = None,
        user_subject: str | None = None,
    ) -> list[dict[str, Any]]:
        ...


class PoolQueryable:
    """Thread-safe psycopg3 ConnectionPool adapter applying transaction-local RLS context."""

    def __init__(self, pool: ConnectionPool) -> None:
        self._pool = pool

    def query(
        self,
        sql: str,
        params: Sequence[Any] = (),
        *,
        tenant_id: str | None = None,
        user_subject: str | None = None,
    ) -> list[dict[str, Any]]:
        with self._pool.connection() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                if tenant_id is not None or user_subject is not None:
                    cur.execute(
                        "SELECT set_config('app.current_tenant_id', %s, true), "
                        "set_config('app.current_user_subject', %s, true)",
                        (tenant_id or "", user_subject or ""),
                    )
                cur.execute(sql, tuple(params) if params else None)
                if cur.description is None:
                    return []
                return list(cur.fetchall())


def _normalize_sources(sources: Sequence[str] | None) -> list[str]:
    if not sources:
        return []
    out: list[str] = []
    for raw in sources:
        s = str(raw or "").strip().lower()
        if s and s != "all" and s not in out:
            out.append(s)
    return out


class GoldV2Repository(ProvenanceQueriesMixin, CatalogQueriesMixin):
    """Data-access layer over Gold v2 multi-tenant views and tables (0005-0012)."""

    def __init__(self, db: Queryable, gold_schema: str = "gold") -> None:
        self._db = db
        self.g = assert_safe_identifier(gold_schema)

    def _q(
        self,
        sql: str,
        params: Sequence[Any] = (),
        *,
        tenant_id: str | None = None,
        user_subject: str | None = None,
    ) -> list[dict[str, Any]]:
        return self._db.query(sql, params, tenant_id=tenant_id, user_subject=user_subject)

    def ping(self) -> None:
        self._q("SELECT 1 AS ok")

    def check_readiness(self) -> dict[str, Any]:
        self.ping()
        rows = self._q(
            """
            SELECT table_name, table_type
            FROM information_schema.tables
            WHERE table_schema = %s
            """,
            (self.g,),
        )
        tables = {r["table_name"] for r in rows if r["table_type"] == "BASE TABLE"}
        views = {r["table_name"] for r in rows if r["table_type"] == "VIEW"}
        missing_views = sorted(set(V2_EXPECTED_VIEWS) - views)
        return {
            "status": "ok" if not missing_views else "degraded",
            "gold_schema": self.g,
            "base_table_count": len(tables),
            "views_found": sorted(views & set(V2_EXPECTED_VIEWS)),
            "missing_views": missing_views,
        }

    def list_migrations(self) -> list[dict[str, Any]]:
        has_tbl = self._q(
            """
            SELECT 1 AS ok
            FROM information_schema.tables
            WHERE table_schema = %s AND table_name = 'schema_migrations'
            """,
            (self.g,),
        )
        if not has_tbl:
            return []
        return self._q(
            f"SELECT version, major_version, version_label, checksum, applied_at "
            f"FROM {self.g}.schema_migrations ORDER BY version ASC"
        )

    def get_auth_entitlement_snapshot(
        self,
        *,
        tenant_id: str,
        user_subject: str,
    ) -> dict[str, Any]:
        """Verify active tenant membership, tenant settings, and entitled sources."""
        member_rows = self._q(
            f"""
            SELECT
                t.tenant_id::text AS tenant_id,
                t.tenant_code,
                t.status AS tenant_status,
                tm.role AS db_role,
                tm.allowed_classifications AS member_classifications,
                COALESCE(ts.api_freshness_ttl_hours, 24) AS api_freshness_ttl_hours,
                COALESCE(ts.candidate_matching_policy, 'strict_clinical_drug') AS candidate_matching_policy,
                COALESCE(ts.show_unverified_crosswalks, FALSE) AS show_unverified_crosswalks
            FROM {self.g}.tenants t
            JOIN {self.g}.tenant_memberships tm
              ON tm.tenant_id = t.tenant_id
            LEFT JOIN {self.g}.tenant_settings ts
              ON ts.tenant_id = t.tenant_id
            WHERE t.tenant_id = %s::uuid
              AND t.status = 'active'
              AND tm.user_subject = %s
              AND tm.is_active = TRUE
            LIMIT 1
            """,
            (tenant_id, user_subject),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        if not member_rows:
            return {"active": False, "tenant_id": tenant_id, "user_subject": user_subject}

        member = member_rows[0]
        ent_rows = self._q(
            f"""
            SELECT
                s.source_id::text AS source_id,
                s.source_code,
                s.visibility_scope,
                tse.allowed_classifications,
                tse.expires_at AS entitlement_expires_at,
                sp.clinical_display_allowed,
                sp.commercial_display_allowed,
                sp.license_expires_at
            FROM {self.g}.tenant_source_entitlements tse
            JOIN {self.g}.sources s ON s.source_id = tse.source_id
            JOIN {self.g}.source_policies sp ON sp.source_id = s.source_id
            WHERE tse.tenant_id = %s::uuid
              AND tse.is_allowed = TRUE
              AND (tse.expires_at IS NULL OR tse.expires_at > NOW())
              AND s.is_active = TRUE
              AND (s.visibility_scope <> 'tenant_private' OR s.owner_tenant_id = %s::uuid)
              AND (sp.license_expires_at IS NULL OR sp.license_expires_at > NOW())
            ORDER BY s.source_id ASC
            """,
            (tenant_id, tenant_id),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        expiries: list[Any] = []
        for er in ent_rows:
            if er.get("entitlement_expires_at"):
                expiries.append(er["entitlement_expires_at"])
            if er.get("license_expires_at"):
                expiries.append(er["license_expires_at"])

        return {
            "active": True,
            "tenant_id": tenant_id,
            "tenant_code": member["tenant_code"],
            "user_subject": user_subject,
            "db_role": member["db_role"],
            "member_classifications": list(member["member_classifications"] or []),
            "api_freshness_ttl_hours": int(member["api_freshness_ttl_hours"] or 24),
            "candidate_matching_policy": str(member["candidate_matching_policy"]),
            "show_unverified_crosswalks": bool(member["show_unverified_crosswalks"]),
            "entitled_sources": ent_rows,
            "expiry_timestamps": expiries,
        }

    def get_stats(self, *, tenant_id: str, user_subject: str) -> dict[str, Any]:
        counts = self._q(
            f"""
            SELECT
                (SELECT COUNT(*) FROM {self.g}.clinical_drugs WHERE status = 'active') AS clinical_drugs,
                (SELECT COUNT(*) FROM {self.g}.ingredients WHERE status = 'active') AS ingredients,
                (SELECT COUNT(*) FROM {self.g}.branded_drugs WHERE status = 'active') AS branded_drugs,
                (SELECT COUNT(*) FROM {self.g}.presentations WHERE status = 'active') AS presentations,
                (SELECT COUNT(*) FROM {self.g}.source_offers) AS visible_offers,
                (SELECT COUNT(*) FROM {self.g}.hospital_formulary WHERE is_active = TRUE) AS hospital_formulary_items
            """,
            (),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        return counts[0] if counts else {}

    def _entity_alias_predicate(self, alias_tbl: str = "ea", am_alias: str = "am") -> str:
        return (
            f"({alias_tbl}.presentation_id = {am_alias}.presentation_id "
            f"OR {alias_tbl}.branded_drug_id = {am_alias}.branded_drug_id "
            f"OR {alias_tbl}.clinical_drug_id = {am_alias}.clinical_drug_id "
            f"OR ({alias_tbl}.ingredient_id IS NOT NULL AND EXISTS ("
            f"SELECT 1 FROM {self.g}.clinical_drug_ingredients cdi_{alias_tbl} "
            f"WHERE cdi_{alias_tbl}.clinical_drug_id = {am_alias}.clinical_drug_id "
            f"AND cdi_{alias_tbl}.ingredient_id = {alias_tbl}.ingredient_id)))"
        )

    def _hospital_alias_predicate(self, alias_tbl: str = "ha", am_alias: str = "am") -> str:
        return (
            f"{alias_tbl}.tenant_id = {self.g}.fn_current_tenant_id() "
            f"AND ({alias_tbl}.formulary_id = {am_alias}.hospital_formulary_id "
            f"OR {alias_tbl}.presentation_id = {am_alias}.presentation_id "
            f"OR {alias_tbl}.branded_drug_id = {am_alias}.branded_drug_id "
            f"OR {alias_tbl}.clinical_drug_id = {am_alias}.clinical_drug_id "
            f"OR ({alias_tbl}.ingredient_id IS NOT NULL AND EXISTS ("
            f"SELECT 1 FROM {self.g}.clinical_drug_ingredients cdi_{alias_tbl} "
            f"WHERE cdi_{alias_tbl}.clinical_drug_id = {am_alias}.clinical_drug_id "
            f"AND cdi_{alias_tbl}.ingredient_id = {alias_tbl}.ingredient_id)))"
        )

    def _follow_merge_chain(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        table: str,
        id_col: str,
        target_id: str,
        max_hops: int = 6,
    ) -> tuple[str, str | None]:
        """Resolve a merged entity UUID across up to max_hops of merged_into_id."""
        current = target_id
        visited: set[str] = {current}
        for _ in range(max_hops):
            rows = self._q(
                f"SELECT {id_col}::text AS id, status, merged_into_id::text AS merged_into_id "
                f"FROM {self.g}.{table} WHERE {id_col} = %s::uuid LIMIT 1",
                (current,),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )
            if not rows:
                break
            row = rows[0]
            nxt = row.get("merged_into_id")
            if row.get("status") == "merged" and nxt and nxt not in visited:
                visited.add(nxt)
                current = nxt
                continue
            break
        return current, (target_id if current != target_id else None)

    def _build_source_scope_clause(self, sources: Sequence[str] | None, alias: str = "am") -> tuple[str, list[Any]]:
        """Filter across selective database scopes ('abdm', 'tata_1mg', 'hospital', or combinations)."""
        cleaned = _normalize_sources(sources)
        if not cleaned:
            return "", []

        include_hospital = "hospital" in cleaned
        catalog_codes = [s for s in cleaned if s != "hospital"]
        branches: list[str] = []
        params: list[Any] = []

        if include_hospital:
            branches.append(
                f"({alias}.hospital_formulary_id IS NOT NULL "
                f"OR EXISTS (SELECT 1 FROM {self.g}.hospital_formulary hf_cd "
                f"WHERE hf_cd.tenant_id = {self.g}.fn_current_tenant_id() "
                f"AND hf_cd.is_active = TRUE AND hf_cd.presentation_id IS NULL "
                f"AND hf_cd.clinical_drug_id = {alias}.clinical_drug_id))"
            )

        if catalog_codes:
            branches.append(
                f"""(
                    LOWER(COALESCE({alias}.source_code, '')) = ANY(%s::text[])
                    OR EXISTS (
                        SELECT 1
                        FROM {self.g}.presentations p_src
                        JOIN {self.g}.sources s_pres ON s_pres.source_id = p_src.source_id
                        LEFT JOIN {self.g}.clinical_drugs cd_src ON cd_src.clinical_drug_id = p_src.clinical_drug_id
                        LEFT JOIN {self.g}.sources s_cd ON s_cd.source_id = cd_src.source_id
                        WHERE p_src.presentation_id = {alias}.presentation_id
                          AND (LOWER(s_pres.source_code) = ANY(%s::text[]) OR LOWER(COALESCE(s_cd.source_code, '')) = ANY(%s::text[]))
                    )
                    OR EXISTS (
                        SELECT 1
                        FROM {self.g}.canonical_crosswalk cc_src
                        JOIN {self.g}.sources s_cw ON s_cw.source_id = cc_src.source_id
                        WHERE cc_src.mapping_validity_status = 'current'
                          AND cc_src.verification_status <> 'rejected'
                          AND LOWER(s_cw.source_code) = ANY(%s::text[])
                          AND (
                              cc_src.presentation_id = {alias}.presentation_id
                              OR cc_src.clinical_drug_id = {alias}.clinical_drug_id
                              OR cc_src.branded_drug_id = {alias}.branded_drug_id
                          )
                    )
                )"""
            )
            params.extend([catalog_codes, catalog_codes, catalog_codes, catalog_codes])

        return f"({' OR '.join(branches)})", params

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

        if parsed.strength_mg is not None:
            filters.append(
                f"""EXISTS (
                    SELECT 1 FROM {self.g}.clinical_drug_ingredients cdi_s
                    WHERE cdi_s.clinical_drug_id = am.clinical_drug_id
                      AND cdi_s.strength_mg IS NOT NULL
                      AND ABS(cdi_s.strength_mg - %s) <= GREATEST(0.01, %s * 0.01)
                )"""
            )
            params.extend([parsed.strength_mg, parsed.strength_mg])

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
                    OR word_similarity(%s, LOWER(am.presentation_name)) >= %s
                    OR word_similarity(%s, LOWER(am.canonical_name)) >= %s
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
                word_similarity(%s, LOWER(am.presentation_name)) * 0.90,
                word_similarity(%s, LOWER(am.canonical_name)) * 0.88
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
            "ORDER BY presentation_name ASC, presentation_id ASC"
            if deterministic_order
            else "ORDER BY match_score DESC, (hospital_formulary_id IS NOT NULL) DESC, presentation_name ASC, presentation_id ASC"
        )
        all_params = score_params + params + [limit + 1]
        offset_sql = "" if using_cursor else " OFFSET %s"
        if not using_cursor:
            all_params.append(offset)

        # Two-stage candidate pre-filter: avoid evaluating 7 LATERAL jsonb_agg subqueries
        # in gold.api_medicines across all 94k+ rows before filtering/ranking.
        cand_cte_sql = ""
        cand_join_sql = ""
        cand_params: list[Any] = []
        if parsed.clean_text:
            longest_tok = max(parsed.tokens, key=len) if parsed.tokens else parsed.name_text
            tok_pat = f"%{escape_like(longest_tok)}%"
            cand_branches = [
                f"SELECT p.presentation_id FROM {self.g}.presentations p WHERE p.gtin_ean = %s",
                f"SELECT p.presentation_id FROM {self.g}.presentations p WHERE LOWER(p.presentation_name) = %s",
                f"SELECT p.presentation_id FROM {self.g}.presentations p JOIN {self.g}.clinical_drugs cd ON cd.clinical_drug_id = p.clinical_drug_id WHERE LOWER(cd.canonical_name) = %s",
                f"SELECT p.presentation_id FROM {self.g}.presentations p JOIN {self.g}.branded_drugs bd ON bd.branded_drug_id = p.branded_drug_id WHERE LOWER(bd.brand_drug_name) = %s",
                f"SELECT hf.presentation_id FROM {self.g}.hospital_formulary hf WHERE hf.presentation_id IS NOT NULL AND (LOWER(hf.local_drug_code) = %s OR hf.local_name ILIKE %s ESCAPE '\\')",
                f"(SELECT p.presentation_id FROM {self.g}.presentations p WHERE p.presentation_name ILIKE %s ESCAPE '\\' OR p.presentation_name %% %s LIMIT 300)",
                f"(SELECT p.presentation_id FROM {self.g}.presentations p JOIN {self.g}.clinical_drugs cd ON cd.clinical_drug_id = p.clinical_drug_id WHERE cd.canonical_name ILIKE %s ESCAPE '\\' OR cd.canonical_name %% %s LIMIT 300)",
                f"(SELECT p.presentation_id FROM {self.g}.presentations p JOIN {self.g}.branded_drugs bd ON bd.branded_drug_id = p.branded_drug_id WHERE bd.brand_drug_name ILIKE %s ESCAPE '\\' OR bd.brand_drug_name %% %s LIMIT 300)",
                f"(WITH matched_ea AS (SELECT presentation_id, clinical_drug_id, branded_drug_id, ingredient_id FROM {self.g}.entity_aliases WHERE alias_text ILIKE %s ESCAPE '\\' OR alias_text %% %s LIMIT 150) SELECT presentation_id FROM (SELECT presentation_id FROM matched_ea WHERE presentation_id IS NOT NULL UNION ALL SELECT p.presentation_id FROM matched_ea m JOIN {self.g}.presentations p ON p.clinical_drug_id = m.clinical_drug_id UNION ALL SELECT p.presentation_id FROM matched_ea m JOIN {self.g}.presentations p ON p.branded_drug_id = m.branded_drug_id UNION ALL SELECT p.presentation_id FROM matched_ea m JOIN {self.g}.clinical_drug_ingredients cdi ON cdi.ingredient_id = m.ingredient_id JOIN {self.g}.presentations p ON p.clinical_drug_id = cdi.clinical_drug_id) ea_sub LIMIT 150)",
                f"(WITH matched_ha AS (SELECT presentation_id, formulary_id, clinical_drug_id, branded_drug_id, ingredient_id FROM {self.g}.hospital_aliases WHERE alias_text ILIKE %s ESCAPE '\\' OR alias_text %% %s LIMIT 150) SELECT presentation_id FROM (SELECT presentation_id FROM matched_ha WHERE presentation_id IS NOT NULL UNION ALL SELECT hf.presentation_id FROM matched_ha m JOIN {self.g}.hospital_formulary hf ON hf.formulary_id = m.formulary_id WHERE hf.presentation_id IS NOT NULL UNION ALL SELECT p.presentation_id FROM matched_ha m JOIN {self.g}.presentations p ON p.clinical_drug_id = m.clinical_drug_id UNION ALL SELECT p.presentation_id FROM matched_ha m JOIN {self.g}.presentations p ON p.branded_drug_id = m.branded_drug_id UNION ALL SELECT p.presentation_id FROM matched_ha m JOIN {self.g}.clinical_drug_ingredients cdi ON cdi.ingredient_id = m.ingredient_id JOIN {self.g}.presentations p ON p.clinical_drug_id = cdi.clinical_drug_id) ha_sub LIMIT 150)",
                f"(SELECT so.presentation_id FROM {self.g}.source_offers so WHERE so.source_title ILIKE %s ESCAPE '\\' OR COALESCE(so.raw_salt_text, '') ILIKE %s ESCAPE '\\' LIMIT 150)",
            ]
            cand_params.extend([
                parsed.clean_text,
                clean_lower,
                clean_lower,
                clean_lower,
                clean_lower, clean_pat,
                tok_pat, longest_tok,
                tok_pat, longest_tok,
                tok_pat, longest_tok,
                tok_pat, longest_tok,
                tok_pat, longest_tok,
                tok_pat, tok_pat,
            ])
            if parsed.is_numeric_sctid:
                cand_branches.insert(
                    1,
                    f"SELECT p.presentation_id FROM {self.g}.presentations p JOIN {self.g}.clinical_drugs cd ON cd.clinical_drug_id = p.clinical_drug_id WHERE cd.abdm_generic_sctid = %s::bigint",
                )
                cand_branches.insert(
                    2,
                    f"SELECT p.presentation_id FROM {self.g}.presentations p JOIN {self.g}.branded_drugs bd ON bd.branded_drug_id = p.branded_drug_id WHERE bd.abdm_brand_sctid = %s::bigint",
                )
                cand_params = [parsed.clean_text, parsed.clean_text, parsed.clean_text] + cand_params[1:]
            cand_cte_sql = f"WITH candidate_pres AS MATERIALIZED (SELECT DISTINCT presentation_id FROM ({' UNION ALL '.join(cand_branches)}) sub LIMIT 500) "
            cand_join_sql = "JOIN candidate_pres cp ON cp.presentation_id = am.presentation_id"
        elif not dosage_form and not availability_status and prescription_required is None and not sources:
            cursor_cand_sql = "WHERE (p.presentation_name, p.presentation_id::text) > (%s, %s)" if decoded_cursor else ""
            if decoded_cursor:
                cand_params.extend([decoded_cursor[0], decoded_cursor[1]])
            cand_params.append(limit + offset + 5)
            cand_cte_sql = (
                f"WITH candidate_pres AS MATERIALIZED ("
                f"SELECT p.presentation_id FROM {self.g}.presentations p {cursor_cand_sql} "
                f"ORDER BY p.presentation_name ASC, p.presentation_id ASC LIMIT %s) "
            )
            cand_join_sql = "JOIN candidate_pres cp ON cp.presentation_id = am.presentation_id"

        rows = self._q(
            f"""
            {cand_cte_sql}SELECT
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
                ({score_sql}) AS match_score,
                ({reason_sql}) AS match_reason,
                cw.confidence_score AS crosswalk_confidence,
                cw.verification_status AS crosswalk_verification_status,
                cw.match_method AS crosswalk_match_method
            FROM {self.g}.api_medicines am
            {cand_join_sql}
            LEFT JOIN LATERAL (
                SELECT cc.confidence_score, cc.verification_status, cc.match_method
                FROM {self.g}.canonical_crosswalk cc
                WHERE cc.mapping_validity_status = 'current'
                  AND cc.verification_status IN {cw_allowed_statuses}
                  AND (cc.presentation_id = am.presentation_id OR cc.clinical_drug_id = am.clinical_drug_id)
                ORDER BY cc.confidence_score DESC
                LIMIT 1
            ) cw ON TRUE
            {where_sql}
            {order_sql}
            LIMIT %s{offset_sql}
            """,
            cand_params + all_params,
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        has_more = len(rows) > limit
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
            (pid, cid),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )
        base_cd = base_rows[0] if base_rows else {"dose_form_id": None, "ing_ids": [], "ingredient_count": 0}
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
            alt_params: list[Any] = [base_cd["dose_form_id"], cid, int(base_cd["ingredient_count"])]
            if policy == "same_ingredient_and_form":
                alt_params.append(base_cd["dose_form_id"])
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
                        WHEN cd.dose_form_id IS NOT DISTINCT FROM %s::uuid THEN 'strength_alternative'
                        ELSE 'form_or_release_variant'
                    END AS candidate_tier,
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

        strength_alts = [r for r in alt_rows[:limit] if r.get("candidate_tier") == "strength_alternative"]
        form_vars = [r for r in alt_rows[:limit] if r.get("candidate_tier") == "form_or_release_variant"]
        return {
            "presentation_id": pid,
            "clinical_drug_id": cid,
            "redirected_from_merged_id": redirected_from,
            "base_clinical_drug": base_cd,
            "policy_applied": policy,
            "items": exact_rows[:limit],
            "alternatives": strength_alts,
            "form_variants": form_vars,
            "brand_family_siblings": brand_family_rows,
            "limit": limit,
            "offset": offset,
            "has_more": (len(exact_rows) > limit) or (len(alt_rows) > limit),
        }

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
            if item.get("strength_mg") is not None:
                mg_val = Decimal(str(item["strength_mg"]))
                strength_filters_sql.append(
                    f"""EXISTS (
                        SELECT 1 FROM {self.g}.clinical_drug_ingredients cdi_st
                        WHERE cdi_st.clinical_drug_id = cd.clinical_drug_id
                          AND cdi_st.ingredient_id = %s::uuid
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
                    cd.canonical_name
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
                        cd.canonical_name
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
