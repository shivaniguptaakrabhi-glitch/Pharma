"""FastAPI read/diagnostic API exposing all Gold tables, API views, and Silver health endpoints."""

from __future__ import annotations

import os
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

import psycopg
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query
from psycopg import sql
from psycopg.rows import dict_row

from gold.build_tables import GOLD_BUSINESS_TABLES, check_gold_child_integrity, check_gold_integrity
from gold.queries import get_medicine_by_id, get_medicine_by_uuid, get_substitutes, search_medicines
from silver.coverage import compute_silver_coverage

load_dotenv(override=False)


def _resolve_dsn(explicit_dsn: str | None = None) -> str:
    dsn = (
        explicit_dsn
        or os.getenv("API_DATABASE_URL")
        or os.getenv("DATABASE_URL")
        or os.getenv("DESTINATION__POSTGRES__CREDENTIALS")
    )
    if not dsn:
        raise HTTPException(
            status_code=503,
            detail="Database DSN is not configured. Set API_DATABASE_URL or DATABASE_URL.",
        )
    return dsn


def _paginate(
    conn_dsn: str,
    stmt: sql.Composed,
    params: list[Any],
    limit: int,
    offset: int,
) -> dict[str, Any]:
    bounded_limit = max(1, min(int(limit), 100))
    bounded_offset = max(0, int(offset))
    with psycopg.connect(conn_dsn, row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(stmt, params + [bounded_limit + 1, bounded_offset])
            rows = cur.fetchall()
    return {
        "items": rows[:bounded_limit],
        "limit": bounded_limit,
        "offset": bounded_offset,
        "has_more": len(rows) > bounded_limit,
    }


def _fetch_medicine_child_rows(
    dsn: str,
    gold_schema: str,
    table_name: str,
    medicine_id: str,
    order_clause: sql.SQL,
    *,
    extra_filter: tuple[sql.SQL, Any] | None = None,
) -> list[dict[str, Any]]:
    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(
                sql.SQL("SELECT 1 FROM {g}.medicines WHERE medicine_id = %s").format(
                    g=sql.Identifier(gold_schema)
                ),
                (medicine_id,),
            )
            if cur.fetchone() is None:
                raise HTTPException(status_code=404, detail=f"Medicine '{medicine_id}' not found.")

            params: list[Any] = [medicine_id]
            where_sql = sql.SQL("WHERE medicine_id = %s")
            if extra_filter is not None:
                where_sql = where_sql + sql.SQL(" AND ") + extra_filter[0]
                params.append(extra_filter[1])

            cur.execute(
                sql.SQL("SELECT * FROM {g}.{tbl} {where_sql} {order_clause}").format(
                    g=sql.Identifier(gold_schema),
                    tbl=sql.Identifier(table_name),
                    where_sql=where_sql,
                    order_clause=order_clause,
                ),
                params,
            )
            return cur.fetchall()


def create_app(
    dsn: str | None = None,
    *,
    gold_schema: str = "gold",
    silver_schema: str = "pharma",
) -> FastAPI:
    """Build and configure the FastAPI application over Gold/Silver PostgreSQL schemas."""
    app = FastAPI(
        title="Tata 1mg Pharma Warehouse API",
        description="Read & diagnostics API over the 10 normalized Gold tables, views, and Silver pipeline metadata.",
        version="1.0.0",
    )

    def _dsn() -> str:
        return _resolve_dsn(dsn)

    @app.get("/", tags=["health"])
    def root() -> dict[str, Any]:
        """API overview and interactive documentation links."""
        return {
            "service": "Tata 1mg Pharma Warehouse API",
            "docs": "/docs",
            "redoc": "/redoc",
            "health": "/health",
            "stats": "/stats",
            "gold_schema": gold_schema,
            "silver_schema": silver_schema,
        }

    @app.get("/health", tags=["health"])
    def health() -> dict[str, Any]:
        """Verify PostgreSQL connectivity and presence of all 10 Gold business tables."""
        db_dsn = _dsn()
        try:
            with psycopg.connect(db_dsn, row_factory=dict_row) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1 AS ok")
                    cur.execute(
                        """
                        SELECT table_name
                        FROM information_schema.tables
                        WHERE table_schema = %s AND table_type = 'BASE TABLE'
                        """,
                        (gold_schema,),
                    )
                    tables = {r["table_name"] for r in cur.fetchall()}
                    med_count = 0
                    if "medicines" in tables:
                        cur.execute(
                            sql.SQL("SELECT COUNT(*) AS c FROM {g}.medicines").format(
                                g=sql.Identifier(gold_schema)
                            )
                        )
                        med_count = int(cur.fetchone()["c"])
        except psycopg.Error as exc:
            raise HTTPException(status_code=503, detail=f"PostgreSQL unavailable: {exc}") from exc

        missing = sorted(set(GOLD_BUSINESS_TABLES) - tables)
        return {
            "status": "ok" if not missing else "degraded",
            "gold_schema": gold_schema,
            "gold_tables_found": len(tables & set(GOLD_BUSINESS_TABLES)),
            "missing_gold_tables": missing,
            "gold_medicines_count": med_count,
        }

    @app.get("/stats", tags=["health"])
    def warehouse_stats() -> dict[str, Any]:
        """Return row counts for Silver + all 10 Gold tables, plus type/availability breakdowns."""
        db_dsn = _dsn()
        with psycopg.connect(db_dsn, row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT table_schema, table_name
                    FROM information_schema.tables
                    WHERE table_schema IN (%s, %s) AND table_type = 'BASE TABLE'
                    """,
                    (silver_schema, gold_schema),
                )
                present = {(r["table_schema"], r["table_name"]) for r in cur.fetchall()}

                gold_counts: dict[str, int] = {}
                for tbl in GOLD_BUSINESS_TABLES:
                    if (gold_schema, tbl) in present:
                        cur.execute(
                            sql.SQL("SELECT COUNT(*) AS c FROM {g}.{t}").format(
                                g=sql.Identifier(gold_schema),
                                t=sql.Identifier(tbl),
                            )
                        )
                        gold_counts[tbl] = int(cur.fetchone()["c"])
                    else:
                        gold_counts[tbl] = 0

                silver_counts: dict[str, int] = {}
                for tbl in ("medicines", "quarantine_medicines"):
                    if (silver_schema, tbl) in present:
                        cur.execute(
                            sql.SQL("SELECT COUNT(*) AS c FROM {s}.{t}").format(
                                s=sql.Identifier(silver_schema),
                                t=sql.Identifier(tbl),
                            )
                        )
                        silver_counts[tbl] = int(cur.fetchone()["c"])
                    else:
                        silver_counts[tbl] = 0

                breakdowns: dict[str, Any] = {"by_medicine_type": [], "by_availability": [], "images_and_pricing": {}}
                if (gold_schema, "medicines") in present:
                    cur.execute(
                        sql.SQL(
                            "SELECT COALESCE(medicine_type, 'unknown') AS medicine_type, COUNT(*) AS count "
                            "FROM {g}.medicines GROUP BY 1 ORDER BY count DESC"
                        ).format(g=sql.Identifier(gold_schema))
                    )
                    breakdowns["by_medicine_type"] = cur.fetchall()
                    cur.execute(
                        sql.SQL(
                            "SELECT COALESCE(availability_status, 'unknown') AS availability_status, COUNT(*) AS count "
                            "FROM {g}.medicines GROUP BY 1 ORDER BY count DESC"
                        ).format(g=sql.Identifier(gold_schema))
                    )
                    breakdowns["by_availability"] = cur.fetchall()
                    cur.execute(
                        sql.SQL(
                            """
                            SELECT
                                COUNT(*) FILTER (WHERE mrp IS NOT NULL) AS with_mrp,
                                MIN(mrp) AS min_mrp,
                                MAX(mrp) AS max_mrp,
                                ROUND(AVG(mrp), 2) AS avg_mrp,
                                COUNT(*) FILTER (WHERE EXISTS (
                                    SELECT 1 FROM {g}.medicine_images mi WHERE mi.medicine_id = m.medicine_id
                                )) AS with_image,
                                COUNT(*) FILTER (WHERE EXISTS (
                                    SELECT 1 FROM {g}.medicine_images mi
                                    WHERE mi.medicine_id = m.medicine_id AND mi.image_storage_url IS NOT NULL
                                )) AS with_storage_url
                            FROM {g}.medicines m
                            """
                        ).format(g=sql.Identifier(gold_schema))
                    )
                    breakdowns["images_and_pricing"] = cur.fetchone()

        return {
            "silver": silver_counts,
            "gold": gold_counts,
            **breakdowns,
        }

    @app.get("/migrations", tags=["health"])
    def list_migrations() -> dict[str, Any]:
        """List applied SQL migrations recorded in gold.schema_migrations."""
        db_dsn = _dsn()
        with psycopg.connect(db_dsn, row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT 1 FROM information_schema.tables
                    WHERE table_schema = %s AND table_name = 'schema_migrations'
                    """,
                    (gold_schema,),
                )
                if cur.fetchone() is None:
                    return {"items": []}
                cur.execute(
                    sql.SQL("SELECT version, checksum, applied_at FROM {g}.schema_migrations ORDER BY version").format(
                        g=sql.Identifier(gold_schema)
                    )
                )
                return {"items": cur.fetchall()}

    # ------------------------------------------------------------------
    # Medicines search, incremental feed & detail endpoints
    # ------------------------------------------------------------------
    @app.get("/medicines", tags=["medicines"])
    def list_or_search_medicines(
        q: str | None = Query(default=None, description="Fuzzy trigram / substring search on name, salt, generic."),
        medicine_type: str | None = Query(default=None, description="Filter by rx, otc, generic."),
        availability_status: str | None = Query(default=None, description="Filter by availability status."),
        prescription_required: bool | None = Query(default=None, description="Filter by prescription requirement."),
        limit: int = Query(default=25, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
        cursor: str | None = Query(default=None, description="Keyset cursor token from previous page."),
    ) -> dict[str, Any]:
        """Search and paginate medicines from gold.medicines using pg_trgm indexes."""
        try:
            return search_medicines(
                dsn=_dsn(),
                query=q,
                medicine_type=medicine_type,
                availability_status=availability_status,
                prescription_required=prescription_required,
                limit=limit,
                offset=offset,
                cursor=cursor,
                gold_schema=gold_schema,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/medicines/updated-since", tags=["medicines"])
    def medicines_updated_since(
        since: datetime = Query(..., description="ISO-8601 timestamp (inclusive lower bound on updated_at)."),
        limit: int = Query(default=50, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, Any]:
        """Incremental feed of medicines updated at or after `since`, ordered by updated_at ASC."""
        stmt = sql.SQL(
            """
            SELECT
                medicine_id, medicine_uuid, medicine_name, generic_name, medicine_type,
                salt_composition, mrp, price_per_unit, availability_status,
                content_hash, created_at, updated_at
            FROM {g}.medicines
            WHERE updated_at >= %s
            ORDER BY updated_at ASC, medicine_id ASC
            LIMIT %s OFFSET %s
            """
        ).format(g=sql.Identifier(gold_schema))
        res = _paginate(_dsn(), stmt, [since], limit, offset)
        res["since"] = since
        return res

    @app.get("/medicines/by-uuid/{medicine_uuid}", tags=["medicines"])
    def medicine_detail_by_uuid(medicine_uuid: UUID) -> dict[str, Any]:
        """Fetch full joined medicine record from gold.api_medicines by UUID."""
        row = get_medicine_by_uuid(_dsn(), str(medicine_uuid), gold_schema=gold_schema)
        if row is None:
            raise HTTPException(status_code=404, detail=f"Medicine UUID '{medicine_uuid}' not found.")
        return row

    @app.get("/medicines/{medicine_id}", tags=["medicines"])
    def medicine_detail(medicine_id: str) -> dict[str, Any]:
        """Fetch full joined medicine record from gold.api_medicines by medicine_id."""
        row = get_medicine_by_id(_dsn(), medicine_id, gold_schema=gold_schema)
        if row is None:
            raise HTTPException(status_code=404, detail=f"Medicine '{medicine_id}' not found.")
        return row

    # ------------------------------------------------------------------
    # Per-medicine normalized child tables (9 child tables)
    # ------------------------------------------------------------------
    @app.get("/medicines/{medicine_id}/ingredients", tags=["medicine-details"])
    def medicine_ingredients(medicine_id: str) -> dict[str, Any]:
        rows = _fetch_medicine_child_rows(
            _dsn(), gold_schema, "medicine_ingredients", medicine_id, sql.SQL("ORDER BY ingredient_order ASC")
        )
        return {"medicine_id": medicine_id, "items": rows}

    @app.get("/medicines/{medicine_id}/uses", tags=["medicine-details"])
    def medicine_uses(medicine_id: str) -> dict[str, Any]:
        rows = _fetch_medicine_child_rows(
            _dsn(), gold_schema, "medicine_uses", medicine_id, sql.SQL("ORDER BY use_order ASC")
        )
        return {"medicine_id": medicine_id, "items": rows}

    @app.get("/medicines/{medicine_id}/warnings", tags=["medicine-details"])
    def medicine_warnings(medicine_id: str) -> dict[str, Any]:
        rows = _fetch_medicine_child_rows(
            _dsn(), gold_schema, "medicine_warnings", medicine_id, sql.SQL("ORDER BY warning_order ASC")
        )
        return {"medicine_id": medicine_id, "items": rows}

    @app.get("/medicines/{medicine_id}/side-effects", tags=["medicine-details"])
    def medicine_side_effects(medicine_id: str) -> dict[str, Any]:
        rows = _fetch_medicine_child_rows(
            _dsn(), gold_schema, "medicine_side_effects", medicine_id, sql.SQL("ORDER BY side_effect_order ASC")
        )
        return {"medicine_id": medicine_id, "items": rows}

    @app.get("/medicines/{medicine_id}/drug-interactions", tags=["medicine-details"])
    def medicine_drug_interactions(medicine_id: str) -> dict[str, Any]:
        rows = _fetch_medicine_child_rows(
            _dsn(), gold_schema, "medicine_drug_interactions", medicine_id, sql.SQL("ORDER BY interaction_order ASC")
        )
        return {"medicine_id": medicine_id, "items": rows}

    @app.get("/medicines/{medicine_id}/food-interactions", tags=["medicine-details"])
    def medicine_food_interactions(medicine_id: str) -> dict[str, Any]:
        rows = _fetch_medicine_child_rows(
            _dsn(), gold_schema, "medicine_food_interactions", medicine_id, sql.SQL("ORDER BY interaction_order ASC")
        )
        return {"medicine_id": medicine_id, "items": rows}

    @app.get("/medicines/{medicine_id}/safety", tags=["medicine-details"])
    def medicine_safety(
        medicine_id: str,
        interaction_type: str | None = Query(default=None, description="Optional topic e.g. Alcohol, Kidney, Liver."),
    ) -> dict[str, Any]:
        extra = (sql.SQL("LOWER(interaction_type) = LOWER(%s)"), interaction_type.strip()) if interaction_type else None
        rows = _fetch_medicine_child_rows(
            _dsn(),
            gold_schema,
            "medicine_safety_interactions",
            medicine_id,
            sql.SQL("ORDER BY interaction_type ASC"),
            extra_filter=extra,
        )
        return {"medicine_id": medicine_id, "items": rows}

    @app.get("/medicines/{medicine_id}/images", tags=["medicine-details"])
    def medicine_images(medicine_id: str) -> dict[str, Any]:
        rows = _fetch_medicine_child_rows(
            _dsn(),
            gold_schema,
            "medicine_images",
            medicine_id,
            sql.SQL("ORDER BY is_primary DESC, image_order ASC"),
        )
        return {"medicine_id": medicine_id, "items": rows}

    @app.get("/medicines/{medicine_id}/parties", tags=["medicine-details"])
    def medicine_parties(medicine_id: str) -> dict[str, Any]:
        rows = _fetch_medicine_child_rows(
            _dsn(), gold_schema, "medicine_parties", medicine_id, sql.SQL("ORDER BY party_role ASC")
        )
        return {"medicine_id": medicine_id, "items": rows}

    # ------------------------------------------------------------------
    # Substitutes, Ingredients, Taxonomy, Parties & Cross-Medicine Discovery
    # ------------------------------------------------------------------
    @app.get("/substitutes", tags=["discovery"])
    def list_substitutes(
        salt_composition: str | None = Query(default=None, description="Exact salt_composition string."),
        medicine_id: str | None = Query(default=None, description="Lookup substitutes sharing this medicine's salt."),
        limit: int = Query(default=25, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, Any]:
        """Find medicines sharing a salt_composition sorted by lowest price_per_unit / mrp."""
        db_dsn = _dsn()
        resolved_salt = salt_composition
        if not resolved_salt:
            if not medicine_id:
                raise HTTPException(status_code=400, detail="Provide either salt_composition or medicine_id.")
            med = get_medicine_by_id(db_dsn, medicine_id, gold_schema=gold_schema)
            if med is None:
                raise HTTPException(status_code=404, detail=f"Medicine '{medicine_id}' not found.")
            resolved_salt = med.get("salt_composition")
            if not resolved_salt:
                return {"salt_composition": None, "items": [], "limit": limit, "offset": offset, "has_more": False}

        res = get_substitutes(db_dsn, resolved_salt, limit=limit, offset=offset, gold_schema=gold_schema)
        res["salt_composition"] = resolved_salt
        return res

    @app.get("/ingredients", tags=["discovery"])
    def list_ingredients(
        q: str | None = Query(default=None, description="Filter ingredient names (substring)."),
        limit: int = Query(default=25, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, Any]:
        """List distinct active ingredients with the number of medicines containing each."""
        params: list[Any] = []
        where_sql = sql.SQL("")
        if q and q.strip():
            where_sql = sql.SQL("WHERE ingredient_name ILIKE %s")
            params.append(f"%{q.strip()}%")
        stmt = sql.SQL(
            """
            SELECT
                ingredient_name,
                MAX(ingredient_slug) AS ingredient_slug,
                COUNT(DISTINCT medicine_id) AS medicine_count
            FROM {g}.medicine_ingredients
            {where_sql}
            GROUP BY ingredient_name
            ORDER BY medicine_count DESC, ingredient_name ASC
            LIMIT %s OFFSET %s
            """
        ).format(g=sql.Identifier(gold_schema), where_sql=where_sql)
        return _paginate(_dsn(), stmt, params, limit, offset)

    @app.get("/ingredients/{ingredient_name}/medicines", tags=["discovery"])
    def medicines_by_ingredient(
        ingredient_name: str,
        limit: int = Query(default=25, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, Any]:
        """List medicines containing an ingredient (case-insensitive match on name or slug)."""
        term = ingredient_name.strip()
        stmt = sql.SQL(
            """
            SELECT DISTINCT
                m.medicine_id, m.medicine_uuid, m.medicine_name, m.salt_composition,
                m.dosage_form, m.mrp, m.price_per_unit, m.availability_status,
                i.ingredient_name, i.ingredient_strength_raw, i.strength_value, i.strength_unit
            FROM {g}.medicine_ingredients i
            JOIN {g}.medicines m ON m.medicine_id = i.medicine_id
            WHERE i.ingredient_name ILIKE %s OR COALESCE(i.ingredient_slug, '') ILIKE %s
            ORDER BY m.medicine_name ASC, m.medicine_id ASC
            LIMIT %s OFFSET %s
            """
        ).format(g=sql.Identifier(gold_schema))
        return _paginate(_dsn(), stmt, [f"%{term}%", f"%{term}%"], limit, offset)

    @app.get("/therapeutic-classes", tags=["discovery"])
    def list_therapeutic_classes(
        q: str | None = Query(default=None, description="Substring filter on therapeutic_class or drug_category."),
        limit: int = Query(default=25, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, Any]:
        """List therapeutic classes and drug categories with medicine counts."""
        params: list[Any] = []
        filters = [sql.SQL("(therapeutic_class IS NOT NULL OR drug_category IS NOT NULL)")]
        if q and q.strip():
            pat = f"%{q.strip()}%"
            filters.append(sql.SQL("(COALESCE(therapeutic_class, '') ILIKE %s OR COALESCE(drug_category, '') ILIKE %s)"))
            params.extend([pat, pat])
        stmt = sql.SQL(
            """
            SELECT
                therapeutic_class,
                drug_category,
                COUNT(*) AS medicine_count
            FROM {g}.medicines
            WHERE {where_sql}
            GROUP BY therapeutic_class, drug_category
            ORDER BY medicine_count DESC, therapeutic_class ASC NULLS LAST
            LIMIT %s OFFSET %s
            """
        ).format(g=sql.Identifier(gold_schema), where_sql=sql.SQL(" AND ").join(filters))
        return _paginate(_dsn(), stmt, params, limit, offset)

    @app.get("/parties", tags=["discovery"])
    def list_parties(
        role: Literal["manufacturer", "marketer"] | None = Query(default=None),
        q: str | None = Query(default=None, description="Substring filter on party name."),
        limit: int = Query(default=25, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, Any]:
        """List distinct manufacturers and marketers with medicine counts."""
        params: list[Any] = []
        filters: list[sql.Composable] = [sql.SQL("party_name IS NOT NULL")]
        if role:
            filters.append(sql.SQL("party_role = %s"))
            params.append(role)
        if q and q.strip():
            filters.append(sql.SQL("party_name ILIKE %s"))
            params.append(f"%{q.strip()}%")
        stmt = sql.SQL(
            """
            SELECT
                party_role,
                party_name,
                MAX(party_external_id) AS party_external_id,
                MAX(pincode) AS pincode,
                COUNT(DISTINCT medicine_id) AS medicine_count
            FROM {g}.medicine_parties
            WHERE {where_sql}
            GROUP BY party_role, party_name
            ORDER BY medicine_count DESC, party_name ASC
            LIMIT %s OFFSET %s
            """
        ).format(g=sql.Identifier(gold_schema), where_sql=sql.SQL(" AND ").join(filters))
        return _paginate(_dsn(), stmt, params, limit, offset)

    @app.get("/parties/{party_name}/medicines", tags=["discovery"])
    def medicines_by_party(
        party_name: str,
        role: Literal["manufacturer", "marketer"] | None = Query(default=None),
        limit: int = Query(default=25, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, Any]:
        """List medicines associated with a manufacturer or marketer name."""
        params: list[Any] = [f"%{party_name.strip()}%"]
        filters: list[sql.Composable] = [sql.SQL("p.party_name ILIKE %s")]
        if role:
            filters.append(sql.SQL("p.party_role = %s"))
            params.append(role)
        stmt = sql.SQL(
            """
            SELECT DISTINCT
                m.medicine_id, m.medicine_uuid, m.medicine_name, m.salt_composition,
                m.mrp, m.price_per_unit, p.party_role, p.party_name, p.pincode
            FROM {g}.medicine_parties p
            JOIN {g}.medicines m ON m.medicine_id = p.medicine_id
            WHERE {where_sql}
            ORDER BY m.medicine_name ASC, m.medicine_id ASC
            LIMIT %s OFFSET %s
            """
        ).format(g=sql.Identifier(gold_schema), where_sql=sql.SQL(" AND ").join(filters))
        return _paginate(_dsn(), stmt, params, limit, offset)

    @app.get("/interactions/drugs", tags=["discovery"])
    def search_drug_interactions(
        drug: str | None = Query(default=None, description="Interacting drug name substring."),
        severity: str | None = Query(default=None, description="Severity e.g. Moderate, Severe, Life-threatening."),
        limit: int = Query(default=25, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, Any]:
        """Search drug-drug interactions across all Gold medicines."""
        params: list[Any] = []
        filters: list[sql.Composable] = []
        if drug and drug.strip():
            filters.append(sql.SQL("d.drug ILIKE %s"))
            params.append(f"%{drug.strip()}%")
        if severity and severity.strip():
            filters.append(sql.SQL("LOWER(COALESCE(d.severity, '')) = LOWER(%s)"))
            params.append(severity.strip())
        where_sql = sql.SQL("WHERE ") + sql.SQL(" AND ").join(filters) if filters else sql.SQL("")
        stmt = sql.SQL(
            """
            SELECT
                m.medicine_id, m.medicine_name, d.drug, d.severity, d.route, d.effect, d.advice
            FROM {g}.medicine_drug_interactions d
            JOIN {g}.medicines m ON m.medicine_id = d.medicine_id
            {where_sql}
            ORDER BY m.medicine_name ASC, d.interaction_order ASC
            LIMIT %s OFFSET %s
            """
        ).format(g=sql.Identifier(gold_schema), where_sql=where_sql)
        return _paginate(_dsn(), stmt, params, limit, offset)

    @app.get("/interactions/safety", tags=["discovery"])
    def search_safety_interactions(
        interaction_type: str | None = Query(default=None, description="Topic e.g. Kidney, Liver, Alcohol, Pregnancy."),
        status: str | None = Query(default=None, description="Safety status e.g. CAUTION, UNSAFE, SAFE IF PRESCRIBED."),
        limit: int = Query(default=25, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, Any]:
        """Filter medicines by safety interaction topic and status."""
        params: list[Any] = []
        filters: list[sql.Composable] = []
        if interaction_type and interaction_type.strip():
            filters.append(sql.SQL("LOWER(s.interaction_type) = LOWER(%s)"))
            params.append(interaction_type.strip())
        if status and status.strip():
            filters.append(sql.SQL("UPPER(COALESCE(s.status, '')) = UPPER(%s)"))
            params.append(status.strip())
        where_sql = sql.SQL("WHERE ") + sql.SQL(" AND ").join(filters) if filters else sql.SQL("")
        stmt = sql.SQL(
            """
            SELECT
                m.medicine_id, m.medicine_name, s.interaction_type, s.status, s.description
            FROM {g}.medicine_safety_interactions s
            JOIN {g}.medicines m ON m.medicine_id = s.medicine_id
            {where_sql}
            ORDER BY m.medicine_name ASC, s.interaction_type ASC
            LIMIT %s OFFSET %s
            """
        ).format(g=sql.Identifier(gold_schema), where_sql=where_sql)
        return _paginate(_dsn(), stmt, params, limit, offset)

    # ------------------------------------------------------------------
    # Pipeline Diagnostics (Silver Coverage, Quarantine & Gold Integrity)
    # ------------------------------------------------------------------
    @app.get("/pipeline/silver/coverage", tags=["pipeline-diagnostics"])
    def silver_coverage_report() -> dict[str, Any]:
        """Compute Silver schema coverage report against schema/medicine_schema.yaml."""
        return compute_silver_coverage(dsn=_dsn(), silver_schema=silver_schema)

    @app.get("/pipeline/silver/quarantine", tags=["pipeline-diagnostics"])
    def list_silver_quarantine(
        medicine_id: str | None = Query(default=None),
        source_key: str | None = Query(default=None),
        limit: int = Query(default=25, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, Any]:
        """Inspect quarantined validation/duplicate records in Silver."""
        db_dsn = _dsn()
        with psycopg.connect(db_dsn, row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT 1 FROM information_schema.tables
                    WHERE table_schema = %s AND table_name = 'quarantine_medicines'
                    """,
                    (silver_schema,),
                )
                if cur.fetchone() is None:
                    return {"items": [], "limit": limit, "offset": offset, "has_more": False}

        params: list[Any] = []
        filters: list[sql.Composable] = []
        if medicine_id:
            filters.append(sql.SQL("medicine_id = %s"))
            params.append(medicine_id)
        if source_key:
            filters.append(sql.SQL("source_key = %s"))
            params.append(source_key)
        where_sql = sql.SQL("WHERE ") + sql.SQL(" AND ").join(filters) if filters else sql.SQL("")
        stmt = sql.SQL(
            """
            SELECT quarantine_id, medicine_id, source_url, source_key, record_index, validation_errors, raw_payload, failed_at
            FROM {s}.quarantine_medicines
            {where_sql}
            ORDER BY failed_at DESC, quarantine_id ASC
            LIMIT %s OFFSET %s
            """
        ).format(s=sql.Identifier(silver_schema), where_sql=where_sql)
        return _paginate(db_dsn, stmt, params, limit, offset)

    @app.get("/pipeline/gold/integrity", tags=["pipeline-diagnostics"])
    def gold_integrity_report() -> dict[str, Any]:
        """Run Gold parent and child table integrity checks live against PostgreSQL."""
        db_dsn = _dsn()
        parent_check = check_gold_integrity(db_dsn, silver_schema=silver_schema, gold_schema=gold_schema)
        child_check = check_gold_child_integrity(db_dsn, silver_schema=silver_schema, gold_schema=gold_schema)
        return {
            "passed": bool(parent_check["passed"] and child_check["passed"]),
            "gold_medicines": parent_check,
            "gold_child_tables": child_check,
        }

    return app


app = create_app()
