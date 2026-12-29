"""PostgreSQL v2 repository supporting selective source filters, ranked pg_trgm/alias search, composition matching, tiered candidates, nomenclature crosswalks, and regimen data."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Any, Literal, Protocol, Sequence

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from pharma_core.catalog_queries import CatalogQueriesMixin
from pharma_core.clinical_queries import ClinicalQueriesMixin
from pharma_core.medicine_queries import ChildKind, MedicineQueriesMixin
from pharma_core.provenance_queries import ProvenanceQueriesMixin
from pharma_core.search_queries import SearchQueriesMixin, _normalize_sources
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


class GoldV2Repository(
    SearchQueriesMixin,
    MedicineQueriesMixin,
    ClinicalQueriesMixin,
    ProvenanceQueriesMixin,
    CatalogQueriesMixin,
):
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

    def _build_source_scope_clause(
        self,
        sources: Sequence[str] | None,
        alias: str = "am",
        *,
        show_unverified_crosswalks: bool = False,
    ) -> tuple[str, list[Any]]:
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
                          AND cc_src.verification_status IN ('auto_approved', 'verified', 'needs_review', 'pending_review')
                          AND ({'TRUE' if show_unverified_crosswalks else "cc_src.verification_status IN ('auto_approved', 'verified')"})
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

