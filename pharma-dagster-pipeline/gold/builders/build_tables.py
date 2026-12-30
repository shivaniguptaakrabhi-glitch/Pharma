"""Incremental, persistent Gold builder across 10 normalized PostgreSQL tables."""

from __future__ import annotations

import argparse
import logging
import os
from typing import Any

import psycopg
from dotenv import load_dotenv
from psycopg import sql

from gold.ops.migrate import apply_migrations

load_dotenv()
logger = logging.getLogger(__name__)

DEFAULT_API_READONLY_ROLE = "pharma_api_ro"

GOLD_BUSINESS_TABLES = (
    "medicines",
    "medicine_ingredients",
    "medicine_uses",
    "medicine_warnings",
    "medicine_side_effects",
    "medicine_drug_interactions",
    "medicine_food_interactions",
    "medicine_safety_interactions",
    "medicine_images",
    "medicine_parties",
)

GOLD_V2_BUSINESS_TABLES = frozenset(
    {
        "tenants",
        "tenant_memberships",
        "tenant_settings",
        "sources",
        "source_policies",
        "tenant_source_entitlements",
        "ingestion_batches",
        "source_medicine_records",
        "dose_forms",
        "routes_of_administration",
        "brand_families",
        "parties",
        "ingredients",
        "clinical_drugs",
        "clinical_drug_ingredients",
        "clinical_drug_routes",
        "branded_drugs",
        "presentations",
        "canonical_crosswalk",
        "entity_aliases",
        "presentation_images",
        "source_offers",
        "clinical_drug_uses",
        "clinical_drug_warnings",
        "clinical_drug_side_effects",
        "clinical_drug_food_interactions",
        "clinical_drug_interactions",
        "clinical_drug_safety_advice",
        "ingredient_interactions",
        "ingredient_safety_advice",
        "hospital_formulary",
        "hospital_pricing_stock",
        "hospital_aliases",
        "audit_events",
        "medicine_audit_log",
        "crosswalk_history",
    }
)

_MEDICINE_SCALAR_COLS = (
    "medicine_id",
    "medicine_uuid",
    "medicine_name",
    "generic_name",
    "brand_name",
    "medicine_type",
    "dosage_form",
    "strength",
    "route_of_administration",
    "salt_composition",
    "combination_type",
    "prescription_required",
    "therapeutic_class",
    "drug_category",
    "dosage_unit",
    "habit_forming",
    "introduction",
    "benefits",
    "description",
    "mechanism_of_action",
    "how_to_use",
    "if_miss",
    "fact_box",
    "composition_per_unit",
    "packaging",
    "package",
    "pack_quantity",
    "pack_unit",
    "packaging_type",
    "storage",
    "storage_temperature_min",
    "storage_temperature_max",
    "protect_from_light",
    "protect_from_moisture",
    "mrp",
    "price_currency",
    "price_per_unit",
    "availability_status",
    "source_name",
    "source_url",
    "source_product_id",
    "source_last_updated",
    "lastupdate",
    "reviewed_by",
    "extracted_at",
    "extraction_version",
    "content_hash",
    "additional_data",
)

# All known columns on pharma.medicines routed to gold.medicines or child tables (8, 9, 10).
# Any column outside this set (plus _dlt_*) is preserved dynamically in gold.medicines.additional_data.
_KNOWN_SILVER_MEDICINE_COLS = {
    "medicine_id",
    "medicine_name",
    "generic_name",
    "brand_name",
    "medicine_type",
    "dosage_form",
    "strength",
    "route_of_administration",
    "salt_composition",
    "combination_type",
    "prescription_required",
    "therapeutic_class",
    "drug_category",
    "dosage_unit",
    "habit_forming",
    "introduction",
    "benefits",
    "description",
    "mechanism_of_action",
    "how_to_use",
    "if_miss",
    "fact_box",
    "composition_per_unit",
    "packaging",
    "package",
    "pack_quantity",
    "pack_unit",
    "packaging_type",
    "storage",
    "storage_temperature_min",
    "storage_temperature_max",
    "protect_from_light",
    "protect_from_moisture",
    "mrp",
    "price_currency",
    "price_per_unit",
    "availability_status",
    "source_name",
    "source_url",
    "source_product_id",
    "source_last_updated",
    "lastupdate",
    "reviewed_by",
    "extracted_at",
    "extraction_version",
    "content_hash",
    # Routed to Table 8 (safety_interactions):
    "safety_advise",
    "alcohol_interaction",
    "alcohol_interaction__status",
    "alcohol_interaction__description",
    "pregnancy_interaction",
    "pregnancy_interaction__status",
    "pregnancy_interaction__description",
    "lactation_interaction",
    "lactation_interaction__status",
    "lactation_interaction__description",
    "driving_interaction",
    "driving_interaction__status",
    "driving_interaction__description",
    "kidney_interaction",
    "kidney_interaction__status",
    "kidney_interaction__description",
    "liver_interaction",
    "liver_interaction__status",
    "liver_interaction__description",
    # Routed to Table 9 (medicine_images):
    "product_image_url",
    "image_s3_key",
    "image_storage_url",
    "local_image_path",
    # Routed to Table 10 (medicine_parties):
    "manufacturers",
    "manufacturer_id",
    "manufacturer_address",
    "manufacturer_pincode",
    "marketer_name",
    "marketer_address",
    "marketer_pincode",
    # Child tables materialized as tables by DLT (scalar fallback if single value):
    "use_of",
    "warnings_and_precautions",
    "common_side_effect",
}

_SAFETY_BASE_COLS = (
    ("alcoholInteraction", "alcohol_interaction"),
    ("pregnancyInteraction", "pregnancy_interaction"),
    ("lactationInteraction", "lactation_interaction"),
    ("drivingInteraction", "driving_interaction"),
    ("kidneyInteraction", "kidney_interaction"),
    ("liverInteraction", "liver_interaction"),
)


def _get_columns(cur, schema: str, table: str) -> set[str]:
    cur.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
        """,
        (schema, table),
    )
    return {row[0] for row in cur.fetchall()}


def _col_or_null(cols: set[str], name: str, cast_type: str = "TEXT", alias: str = "m") -> sql.Composed:
    if name in cols:
        return sql.SQL("{a}.{c}").format(a=sql.Identifier(alias), c=sql.Identifier(name))
    return sql.SQL("NULL::{t}").format(t=sql.SQL(cast_type))


def _uuid_sql(expr: sql.Composable) -> sql.Composed:
    return sql.SQL(
        "regexp_replace(md5({expr}), '(.{{8}})(.{{4}})(.{{4}})(.{{4}})(.{{12}})', '\\1-\\2-\\3-\\4-\\5')::uuid"
    ).format(expr=expr)


def _med_uuid_sql(alias: str = "m") -> sql.Composed:
    """Deterministic UUID expression matching gold.medicines.medicine_uuid."""
    return _uuid_sql(sql.SQL("'tata-1mg:' || {a}.medicine_id").format(a=sql.Identifier(alias)))


def _list_order_expr(cols: set[str], alias: str, offset: int = 0) -> sql.Composed:
    """Resolve DLT child list ordering column (_dlt_list_idx)."""
    idx_col = "_dlt_list_idx" if "_dlt_list_idx" in cols else None
    a = sql.Identifier(alias)
    fallback = (
        sql.SQL("ROW_NUMBER() OVER (PARTITION BY m.medicine_id ORDER BY {a}._dlt_id)::integer").format(a=a)
        if offset == 1
        else sql.SQL("(ROW_NUMBER() OVER (PARTITION BY m.medicine_id ORDER BY {a}._dlt_id) - 1 + {off})::integer").format(
            a=a, off=sql.Literal(offset)
        )
    )
    if idx_col is None:
        return fallback
    col_expr = (
        sql.SQL("{a}.{c}::integer + {off}").format(a=a, c=sql.Identifier(idx_col), off=sql.Literal(offset))
        if offset
        else sql.SQL("{a}.{c}::integer").format(a=a, c=sql.Identifier(idx_col))
    )
    return sql.SQL("COALESCE({col_expr}, {fallback})").format(col_expr=col_expr, fallback=fallback)


def _extra_jsonb_sql(cols: set[str], known_cols: set[str], alias: str) -> sql.Composed:
    """Build a JSONB object from any unknown/evolved columns in `cols` (handles >45 cols cleanly)."""
    extra_cols = sorted(c for c in cols if c not in known_cols and not c.startswith("_dlt_"))
    if not extra_cols:
        return sql.SQL("'{}'::jsonb")
    chunks = [extra_cols[i : i + 40] for i in range(0, len(extra_cols), 40)]
    objs = []
    for chunk in chunks:
        pairs = sql.SQL(", ").join(
            sql.SQL("{k}, {a}.{c}").format(
                k=sql.Literal(c),
                a=sql.Identifier(alias),
                c=sql.Identifier(c),
            )
            for c in chunk
        )
        objs.append(sql.SQL("jsonb_strip_nulls(jsonb_build_object({pairs}))").format(pairs=pairs))
    return sql.SQL(" || ").join(objs)


def ensure_api_readonly_role(
    dsn: str,
    role_name: str = DEFAULT_API_READONLY_ROLE,
    password: str | None = None,
    gold_schema: str = "gold",
    silver_schema: str = "pharma",
) -> dict[str, Any]:
    """Create or update a least-privilege read-only API role scoped strictly to Gold."""
    resolved_password = password if password is not None else os.getenv("API_DB_PASSWORD")

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role_name,))
            exists = cur.fetchone() is not None
            if not exists:
                if resolved_password:
                    cur.execute(
                        sql.SQL(
                            "CREATE ROLE {r} WITH LOGIN INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS PASSWORD {pw}"
                        ).format(
                            r=sql.Identifier(role_name),
                            pw=sql.Literal(resolved_password),
                        )
                    )
                else:
                    cur.execute(
                        sql.SQL(
                            "CREATE ROLE {r} WITH LOGIN INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS"
                        ).format(r=sql.Identifier(role_name))
                    )
            else:
                if resolved_password:
                    cur.execute(
                        sql.SQL(
                            "ALTER ROLE {r} WITH LOGIN INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS PASSWORD {pw}"
                        ).format(
                            r=sql.Identifier(role_name),
                            pw=sql.Literal(resolved_password),
                        )
                    )
                else:
                    cur.execute(
                        sql.SQL(
                            "ALTER ROLE {r} WITH LOGIN INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS"
                        ).format(r=sql.Identifier(role_name))
                    )

            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = 'app_reader'")
            if cur.fetchone():
                cur.execute(sql.SQL("GRANT app_reader TO {r}").format(r=sql.Identifier(role_name)))

            cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {g}").format(g=sql.Identifier(gold_schema)))
            cur.execute(
                sql.SQL("GRANT USAGE ON SCHEMA {g} TO {r}").format(
                    g=sql.Identifier(gold_schema),
                    r=sql.Identifier(role_name),
                )
            )
            cur.execute(
                sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {g} TO {r}").format(
                    g=sql.Identifier(gold_schema),
                    r=sql.Identifier(role_name),
                )
            )
            cur.execute(
                sql.SQL("ALTER DEFAULT PRIVILEGES IN SCHEMA {g} GRANT SELECT ON TABLES TO {r}").format(
                    g=sql.Identifier(gold_schema),
                    r=sql.Identifier(role_name),
                )
            )

            cur.execute(
                "SELECT 1 FROM information_schema.schemata WHERE schema_name = %s",
                (silver_schema,),
            )
            if cur.fetchone():
                cur.execute(
                    sql.SQL("REVOKE ALL ON ALL TABLES IN SCHEMA {s} FROM {r}").format(
                        s=sql.Identifier(silver_schema),
                        r=sql.Identifier(role_name),
                    )
                )
                cur.execute(
                    sql.SQL("REVOKE ALL ON SCHEMA {s} FROM {r}").format(
                        s=sql.Identifier(silver_schema),
                        r=sql.Identifier(role_name),
                    )
                )
            cur.execute(
                sql.SQL("REVOKE CREATE ON SCHEMA public FROM {r}").format(r=sql.Identifier(role_name))
            )
        conn.commit()

    return {"role": role_name, "gold_schema": gold_schema, "silver_revoked": silver_schema}


def sync_gold_medicines(
    dsn: str,
    silver_schema: str = "pharma",
    gold_schema: str = "gold",
    confirm_silver_complete: bool = False,
    min_silver_rows: int = 1,
) -> dict[str, Any]:
    """Incrementally sync Table 1 (gold.medicines) from Silver without unsafe deletion."""
    mig_res = apply_migrations(dsn=dsn, gold_schema=gold_schema)

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            med_cols = _get_columns(cur, silver_schema, "medicines")
            if not med_cols:
                raise RuntimeError(f"Silver table {silver_schema}.medicines not found or empty.")

            cur.execute(sql.SQL("SELECT COUNT(*) FROM {s}.medicines").format(s=sql.Identifier(silver_schema)))
            silver_count = int(cur.fetchone()[0])

            deleted = 0
            if confirm_silver_complete:
                if silver_count < max(1, int(min_silver_rows)):
                    raise RuntimeError(
                        f"Refusing destructive Gold deletion: Silver count {silver_count} < min_silver_rows={min_silver_rows}."
                    )
                cur.execute(
                    sql.SQL(
                        """
                        DELETE FROM {g}.medicines g
                        WHERE NOT EXISTS (
                            SELECT 1 FROM {s}.medicines m WHERE m.medicine_id = g.medicine_id
                        )
                        """
                    ).format(g=sql.Identifier(gold_schema), s=sql.Identifier(silver_schema))
                )
                deleted = cur.rowcount or 0

            fact_box_expr = (
                sql.SQL("COALESCE(m.fact_box, '{}'::jsonb)")
                if "fact_box" in med_cols
                else sql.SQL("'{}'::jsonb")
            )
            extra_expr = _extra_jsonb_sql(med_cols, _KNOWN_SILVER_MEDICINE_COLS, "m")
            med_uuid_expr = _med_uuid_sql("m")

            insert_cols = sql.SQL(", ").join(
                [sql.Identifier(c) for c in _MEDICINE_SCALAR_COLS]
                + [sql.Identifier("row_hash"), sql.Identifier("created_at"), sql.Identifier("updated_at")]
            )
            select_cols = sql.SQL(", ").join(
                [sql.SQL("s.{}").format(sql.Identifier(c)) for c in _MEDICINE_SCALAR_COLS]
                + [sql.SQL("s.row_hash"), sql.SQL("NOW()"), sql.SQL("NOW()")]
            )
            update_assigns = sql.SQL(",\n").join(
                [
                    sql.SQL("{col} = EXCLUDED.{col}").format(col=sql.Identifier(c))
                    for c in _MEDICINE_SCALAR_COLS
                    if c != "medicine_uuid"
                ]
                + [sql.SQL("row_hash = EXCLUDED.row_hash"), sql.SQL("updated_at = NOW()")]
            )

            merge_sql = sql.SQL(
                """
                WITH src_raw AS (
                    SELECT
                        m.medicine_id,
                        {med_uuid_expr} AS medicine_uuid,
                        {medicine_name} AS medicine_name,
                        {generic_name} AS generic_name,
                        {brand_name} AS brand_name,
                        {medicine_type} AS medicine_type,
                        {dosage_form} AS dosage_form,
                        {strength} AS strength,
                        {route_of_administration} AS route_of_administration,
                        {salt_composition} AS salt_composition,
                        {combination_type} AS combination_type,
                        {prescription_required} AS prescription_required,
                        {therapeutic_class} AS therapeutic_class,
                        {drug_category} AS drug_category,
                        {dosage_unit} AS dosage_unit,
                        {habit_forming} AS habit_forming,
                        {introduction} AS introduction,
                        {benefits} AS benefits,
                        {description} AS description,
                        {mechanism_of_action} AS mechanism_of_action,
                        {how_to_use} AS how_to_use,
                        {if_miss} AS if_miss,
                        {fact_box_expr} AS fact_box,
                        {composition_per_unit} AS composition_per_unit,
                        {packaging} AS packaging,
                        {package} AS package,
                        {pack_quantity} AS pack_quantity,
                        {pack_unit} AS pack_unit,
                        {packaging_type} AS packaging_type,
                        {storage} AS storage,
                        {storage_temperature_min} AS storage_temperature_min,
                        {storage_temperature_max} AS storage_temperature_max,
                        {protect_from_light} AS protect_from_light,
                        {protect_from_moisture} AS protect_from_moisture,
                        {mrp} AS mrp,
                        {price_currency} AS price_currency,
                        {price_per_unit} AS price_per_unit,
                        {availability_status} AS availability_status,
                        {source_name} AS source_name,
                        {source_url} AS source_url,
                        {source_product_id} AS source_product_id,
                        {source_last_updated} AS source_last_updated,
                        {lastupdate} AS lastupdate,
                        {reviewed_by} AS reviewed_by,
                        {extracted_at} AS extracted_at,
                        {extraction_version} AS extraction_version,
                        {content_hash} AS content_hash,
                        {extra_expr} AS additional_data
                    FROM {s}.medicines m
                ),
                src AS (
                    SELECT sr.*, md5(to_jsonb(sr)::text) AS row_hash
                    FROM src_raw sr
                ),
                upserted AS (
                    INSERT INTO {g}.medicines ({insert_cols})
                    SELECT {select_cols}
                    FROM src s
                    ON CONFLICT (medicine_uuid) DO UPDATE SET
                        {update_assigns}
                    WHERE {g}.medicines.row_hash IS DISTINCT FROM EXCLUDED.row_hash
                    RETURNING (xmax = 0) AS is_inserted
                )
                SELECT
                    (SELECT COUNT(*) FROM src) AS source_count,
                    COALESCE(SUM(CASE WHEN is_inserted THEN 1 ELSE 0 END), 0) AS inserted_count,
                    COALESCE(SUM(CASE WHEN NOT is_inserted THEN 1 ELSE 0 END), 0) AS updated_count
                FROM upserted
                """
            ).format(
                g=sql.Identifier(gold_schema),
                s=sql.Identifier(silver_schema),
                med_uuid_expr=med_uuid_expr,
                medicine_name=_col_or_null(med_cols, "medicine_name"),
                generic_name=_col_or_null(med_cols, "generic_name"),
                brand_name=_col_or_null(med_cols, "brand_name"),
                medicine_type=_col_or_null(med_cols, "medicine_type"),
                dosage_form=_col_or_null(med_cols, "dosage_form"),
                strength=_col_or_null(med_cols, "strength"),
                route_of_administration=_col_or_null(med_cols, "route_of_administration"),
                salt_composition=_col_or_null(med_cols, "salt_composition"),
                combination_type=_col_or_null(med_cols, "combination_type"),
                prescription_required=_col_or_null(med_cols, "prescription_required", "BOOLEAN"),
                therapeutic_class=_col_or_null(med_cols, "therapeutic_class"),
                drug_category=_col_or_null(med_cols, "drug_category"),
                dosage_unit=_col_or_null(med_cols, "dosage_unit"),
                habit_forming=_col_or_null(med_cols, "habit_forming", "BOOLEAN"),
                introduction=_col_or_null(med_cols, "introduction"),
                benefits=_col_or_null(med_cols, "benefits"),
                description=_col_or_null(med_cols, "description"),
                mechanism_of_action=_col_or_null(med_cols, "mechanism_of_action"),
                how_to_use=_col_or_null(med_cols, "how_to_use"),
                if_miss=_col_or_null(med_cols, "if_miss"),
                fact_box_expr=fact_box_expr,
                composition_per_unit=_col_or_null(med_cols, "composition_per_unit"),
                packaging=_col_or_null(med_cols, "packaging"),
                package=_col_or_null(med_cols, "package"),
                pack_quantity=_col_or_null(med_cols, "pack_quantity", "NUMERIC(12,4)"),
                pack_unit=_col_or_null(med_cols, "pack_unit"),
                packaging_type=_col_or_null(med_cols, "packaging_type"),
                storage=_col_or_null(med_cols, "storage"),
                storage_temperature_min=_col_or_null(med_cols, "storage_temperature_min", "NUMERIC(12,4)"),
                storage_temperature_max=_col_or_null(med_cols, "storage_temperature_max", "NUMERIC(12,4)"),
                protect_from_light=_col_or_null(med_cols, "protect_from_light", "BOOLEAN"),
                protect_from_moisture=_col_or_null(med_cols, "protect_from_moisture", "BOOLEAN"),
                mrp=_col_or_null(med_cols, "mrp", "NUMERIC(12,4)"),
                price_currency=_col_or_null(med_cols, "price_currency"),
                price_per_unit=_col_or_null(med_cols, "price_per_unit", "NUMERIC(12,4)"),
                availability_status=_col_or_null(med_cols, "availability_status"),
                source_name=_col_or_null(med_cols, "source_name"),
                source_url=_col_or_null(med_cols, "source_url"),
                source_product_id=_col_or_null(med_cols, "source_product_id"),
                source_last_updated=_col_or_null(med_cols, "source_last_updated", "TIMESTAMPTZ"),
                lastupdate=_col_or_null(med_cols, "lastupdate", "TIMESTAMPTZ"),
                reviewed_by=_col_or_null(med_cols, "reviewed_by"),
                extracted_at=_col_or_null(med_cols, "extracted_at", "TIMESTAMPTZ"),
                extraction_version=_col_or_null(med_cols, "extraction_version"),
                content_hash=_col_or_null(med_cols, "content_hash"),
                extra_expr=extra_expr,
                insert_cols=insert_cols,
                select_cols=select_cols,
                update_assigns=update_assigns,
            )
            cur.execute(merge_sql)
            source_count, inserted, updated = cur.fetchone()
            unchanged = max(0, int(source_count) - int(inserted) - int(updated))

            cur.execute(sql.SQL("SELECT COUNT(*) FROM {g}.medicines").format(g=sql.Identifier(gold_schema)))
            total = int(cur.fetchone()[0])
        conn.commit()

    return {
        "table": f"{gold_schema}.medicines",
        "schema": gold_schema,
        "silver_count": silver_count,
        "row_count": total,
        "inserted": int(inserted),
        "updated": int(updated),
        "unchanged": unchanged,
        "deleted": int(deleted),
        "confirm_silver_complete": confirm_silver_complete,
        "migrations_applied": mig_res["applied"],
    }


def _collect_child_sync_counts(cur, gold_schema: str, gold_table: str) -> dict[str, int]:
    """Read CTE mutation counts and count total rows in a second statement."""
    ins, upd, dlt_cnt = cur.fetchone()
    cur.execute(
        sql.SQL("SELECT COUNT(*) FROM {g}.{gtbl}").format(
            g=sql.Identifier(gold_schema),
            gtbl=sql.Identifier(gold_table),
        )
    )
    tot = int(cur.fetchone()[0])
    return {"inserted": int(ins), "updated": int(upd), "deleted": int(dlt_cnt), "row_count": tot}


def _sync_simple_text_child(
    cur,
    *,
    silver_schema: str,
    gold_schema: str,
    silver_child_table: str,
    silver_scalar_col: str,
    gold_table: str,
    pk_col: str,
    order_col: str,
    text_col: str,
    uid_prefix: str,
) -> dict[str, int]:
    """Reconcile a simple text list child table (uses, warnings, side effects) in 1 bulk query."""
    med_cols = _get_columns(cur, silver_schema, "medicines")
    child_cols = _get_columns(cur, silver_schema, silver_child_table)
    has_child = "_dlt_parent_id" in child_cols and "value" in child_cols
    has_scalar = silver_scalar_col in med_cols

    if not has_child and not has_scalar:
        return {"inserted": 0, "updated": 0, "deleted": 0, "row_count": 0}

    parts: list[sql.Composable] = []
    if has_child:
        order_expr = _list_order_expr(child_cols, "c")
        parts.append(
            sql.SQL(
                """
                SELECT
                    m.medicine_id,
                    {order_expr} AS item_order,
                    c.value AS item_text
                FROM {s}.medicines m
                JOIN {s}.{child} c ON c._dlt_parent_id = m._dlt_id
                WHERE c.value IS NOT NULL AND c.value <> ''
                """
            ).format(
                order_expr=order_expr,
                s=sql.Identifier(silver_schema),
                child=sql.Identifier(silver_child_table),
            )
        )
    if has_scalar:
        parts.append(
            sql.SQL(
                """
                SELECT
                    m.medicine_id,
                    0::integer AS item_order,
                    m.{col}::text AS item_text
                FROM {s}.medicines m
                WHERE m.{col} IS NOT NULL AND m.{col}::text <> ''
                """
            ).format(col=sql.Identifier(silver_scalar_col), s=sql.Identifier(silver_schema))
        )

    union_sql = sql.SQL("\nUNION ALL\n").join(parts)
    pk_expr = _uuid_sql(sql.SQL("{pfx} || sr.medicine_id || ':' || sr.item_order::text").format(pfx=sql.Literal(f"{uid_prefix}:")))
    med_uuid_sr = _med_uuid_sql("sr")
    med_uuid_m = _med_uuid_sql("m")

    reconcile_sql = sql.SQL(
        """
        WITH raw_items AS (
            {union_sql}
        ),
        dedup_items AS (
            SELECT DISTINCT ON (medicine_id, item_order)
                medicine_id,
                item_order,
                item_text
            FROM raw_items
            ORDER BY medicine_id, item_order
        ),
        src AS (
            SELECT
                {pk_expr} AS {pk_col},
                {med_uuid_sr} AS medicine_uuid,
                sr.medicine_id,
                sr.item_order AS {order_col},
                sr.item_text AS {text_col},
                md5(sr.medicine_id || '|' || sr.item_order::text || '|' || sr.item_text) AS row_hash
            FROM dedup_items sr
        ),
        deleted AS (
            DELETE FROM {g}.{gtbl} tgt
            WHERE EXISTS (SELECT 1 FROM {s}.medicines m WHERE {med_uuid_m} = tgt.medicine_uuid)
              AND NOT EXISTS (
                  SELECT 1 FROM src s WHERE s.medicine_uuid = tgt.medicine_uuid AND s.{order_col} = tgt.{order_col}
              )
            RETURNING 1
        ),
        upserted AS (
            INSERT INTO {g}.{gtbl} ({pk_col}, medicine_uuid, medicine_id, {order_col}, {text_col}, row_hash, created_at, updated_at)
            SELECT s.{pk_col}, s.medicine_uuid, s.medicine_id, s.{order_col}, s.{text_col}, s.row_hash, NOW(), NOW()
            FROM src s
            ON CONFLICT (medicine_uuid, {order_col}) DO UPDATE SET
                medicine_id = EXCLUDED.medicine_id,
                {text_col} = EXCLUDED.{text_col},
                row_hash = EXCLUDED.row_hash,
                updated_at = NOW()
            WHERE {g}.{gtbl}.row_hash IS DISTINCT FROM EXCLUDED.row_hash
               OR {g}.{gtbl}.medicine_id IS DISTINCT FROM EXCLUDED.medicine_id
            RETURNING (xmax = 0) AS is_inserted
        )
        SELECT
            COALESCE((SELECT COUNT(*) FROM upserted WHERE is_inserted), 0),
            COALESCE((SELECT COUNT(*) FROM upserted WHERE NOT is_inserted), 0),
            (SELECT COUNT(*) FROM deleted)
        """
    ).format(
        union_sql=union_sql,
        pk_expr=pk_expr,
        med_uuid_sr=med_uuid_sr,
        med_uuid_m=med_uuid_m,
        pk_col=sql.Identifier(pk_col),
        order_col=sql.Identifier(order_col),
        text_col=sql.Identifier(text_col),
        g=sql.Identifier(gold_schema),
        gtbl=sql.Identifier(gold_table),
        s=sql.Identifier(silver_schema),
    )
    cur.execute(reconcile_sql)
    return _collect_child_sync_counts(cur, gold_schema, gold_table)


def _sync_ingredients(cur, silver_schema: str, gold_schema: str) -> dict[str, int]:
    cols = _get_columns(cur, silver_schema, "medicines__ingredients")
    if "_dlt_parent_id" not in cols or "ingredient_name" not in cols:
        return {"inserted": 0, "updated": 0, "deleted": 0, "row_count": 0}

    known = {
        "ingredient_name",
        "ingredient_slug",
        "ingredient_strength_raw",
        "strength_value",
        "strength_unit",
        "strength_mg",
        "ingredient_strength",
        "ingredient_unit",
    }
    extra_expr = _extra_jsonb_sql(cols, known, "i")
    order_expr = _list_order_expr(cols, "i")
    raw_candidates = [
        sql.SQL("i.{}").format(sql.Identifier(c))
        for c in ("ingredient_strength_raw", "ingredient_strength")
        if c in cols
    ]
    raw_expr = (
        sql.SQL("COALESCE({})").format(sql.SQL(", ").join(raw_candidates))
        if raw_candidates
        else sql.SQL("NULL::TEXT")
    )
    unit_candidates = [
        sql.SQL("i.{}").format(sql.Identifier(c))
        for c in ("strength_unit", "ingredient_unit")
        if c in cols
    ]
    unit_expr = (
        sql.SQL("COALESCE({})").format(sql.SQL(", ").join(unit_candidates))
        if unit_candidates
        else sql.SQL("NULL::TEXT")
    )
    val_expr = (
        sql.SQL("i.strength_value::numeric(12,4)")
        if "strength_value" in cols
        else sql.SQL("NULL::numeric(12,4)")
    )
    if "strength_mg" in cols:
        mg_expr = sql.SQL("i.strength_mg::numeric(18,6)")
    elif "strength_value" in cols and unit_candidates:
        mg_expr = sql.SQL(
            """
            CASE LOWER(TRIM(COALESCE({unit_expr}, '')))
                WHEN 'kg' THEN ({val_expr} * 1000000)::numeric(18,6)
                WHEN 'g' THEN ({val_expr} * 1000)::numeric(18,6)
                WHEN 'gm' THEN ({val_expr} * 1000)::numeric(18,6)
                WHEN 'mg' THEN ({val_expr})::numeric(18,6)
                WHEN 'mcg' THEN ({val_expr} * 0.001)::numeric(18,6)
                ELSE NULL::numeric(18,6)
            END
            """
        ).format(unit_expr=unit_expr, val_expr=val_expr)
    else:
        mg_expr = sql.SQL("NULL::numeric(18,6)")
    pk_expr = _uuid_sql(sql.SQL("'ing:' || sr.medicine_id || ':' || sr.ingredient_order::text"))
    med_uuid_sr = _med_uuid_sql("sr")
    med_uuid_m = _med_uuid_sql("m")

    cur.execute(
        sql.SQL(
            """
            WITH src_raw AS (
                SELECT
                    m.medicine_id,
                    {order_expr} AS ingredient_order,
                    i.ingredient_name,
                    {slug_expr} AS ingredient_slug,
                    {raw_expr} AS ingredient_strength_raw,
                    {val_expr} AS strength_value,
                    {unit_expr} AS strength_unit,
                    {mg_expr} AS strength_mg,
                    {extra_expr} AS additional_data
                FROM {s}.medicines m
                JOIN {s}.medicines__ingredients i ON i._dlt_parent_id = m._dlt_id
                WHERE i.ingredient_name IS NOT NULL AND i.ingredient_name <> ''
            ),
            src AS (
                SELECT
                    {pk_expr} AS ingredient_id,
                    {med_uuid_sr} AS medicine_uuid,
                    sr.*,
                    md5(to_jsonb(sr)::text) AS row_hash
                FROM src_raw sr
            ),
            deleted AS (
                DELETE FROM {g}.medicine_ingredients tgt
                WHERE EXISTS (SELECT 1 FROM {s}.medicines m WHERE {med_uuid_m} = tgt.medicine_uuid)
                  AND NOT EXISTS (
                      SELECT 1 FROM src s WHERE s.medicine_uuid = tgt.medicine_uuid AND s.ingredient_order = tgt.ingredient_order
                  )
                RETURNING 1
            ),
            upserted AS (
                INSERT INTO {g}.medicine_ingredients (
                    ingredient_id, medicine_uuid, medicine_id, ingredient_order, ingredient_name, ingredient_slug,
                    ingredient_strength_raw, strength_value, strength_unit, strength_mg, additional_data,
                    row_hash, created_at, updated_at
                )
                SELECT
                    s.ingredient_id, s.medicine_uuid, s.medicine_id, s.ingredient_order, s.ingredient_name, s.ingredient_slug,
                    s.ingredient_strength_raw, s.strength_value, s.strength_unit, s.strength_mg, s.additional_data,
                    s.row_hash, NOW(), NOW()
                FROM src s
                ON CONFLICT (medicine_uuid, ingredient_order) DO UPDATE SET
                    medicine_id = EXCLUDED.medicine_id,
                    ingredient_name = EXCLUDED.ingredient_name,
                    ingredient_slug = EXCLUDED.ingredient_slug,
                    ingredient_strength_raw = EXCLUDED.ingredient_strength_raw,
                    strength_value = EXCLUDED.strength_value,
                    strength_unit = EXCLUDED.strength_unit,
                    strength_mg = EXCLUDED.strength_mg,
                    additional_data = EXCLUDED.additional_data,
                    row_hash = EXCLUDED.row_hash,
                    updated_at = NOW()
                WHERE {g}.medicine_ingredients.row_hash IS DISTINCT FROM EXCLUDED.row_hash
                   OR {g}.medicine_ingredients.medicine_id IS DISTINCT FROM EXCLUDED.medicine_id
                RETURNING (xmax = 0) AS is_inserted
            )
            SELECT
                COALESCE((SELECT COUNT(*) FROM upserted WHERE is_inserted), 0),
                COALESCE((SELECT COUNT(*) FROM upserted WHERE NOT is_inserted), 0),
                (SELECT COUNT(*) FROM deleted)
            """
        ).format(
            order_expr=order_expr,
            slug_expr=_col_or_null(cols, "ingredient_slug", alias="i"),
            raw_expr=raw_expr,
            val_expr=val_expr,
            unit_expr=unit_expr,
            mg_expr=mg_expr,
            extra_expr=extra_expr,
            pk_expr=pk_expr,
            med_uuid_sr=med_uuid_sr,
            med_uuid_m=med_uuid_m,
            s=sql.Identifier(silver_schema),
            g=sql.Identifier(gold_schema),
        )
    )
    return _collect_child_sync_counts(cur, gold_schema, "medicine_ingredients")


def _sync_dict_interaction_child(
    cur,
    *,
    silver_schema: str,
    gold_schema: str,
    silver_child_table: str,
    gold_table: str,
    pk_col: str,
    primary_name_col: str,
    uid_prefix: str,
) -> dict[str, int]:
    """Reconcile drug_drug_interactions or food_interactions with additional_data JSONB."""
    cols = _get_columns(cur, silver_schema, silver_child_table)
    if "_dlt_parent_id" not in cols or primary_name_col not in cols:
        return {"inserted": 0, "updated": 0, "deleted": 0, "row_count": 0}

    known = {primary_name_col, "severity", "route", "effect", "advice"}
    extra_expr = _extra_jsonb_sql(cols, known, "d")
    order_expr = _list_order_expr(cols, "d")
    pk_expr = _uuid_sql(sql.SQL("{pfx} || sr.medicine_id || ':' || sr.interaction_order::text").format(pfx=sql.Literal(f"{uid_prefix}:")))
    med_uuid_sr = _med_uuid_sql("sr")
    med_uuid_m = _med_uuid_sql("m")

    route_sel = (
        sql.SQL("{r} AS route,").format(r=_col_or_null(cols, "route", alias="d"))
        if gold_table == "medicine_drug_interactions"
        else sql.SQL("")
    )
    route_ins_col = sql.SQL("route, ") if gold_table == "medicine_drug_interactions" else sql.SQL("")
    route_sel_col = sql.SQL("s.route, ") if gold_table == "medicine_drug_interactions" else sql.SQL("")
    route_upd = sql.SQL("route = EXCLUDED.route, ") if gold_table == "medicine_drug_interactions" else sql.SQL("")

    cur.execute(
        sql.SQL(
            """
            WITH src_raw AS (
                SELECT
                    m.medicine_id,
                    {order_expr} AS interaction_order,
                    d.{pcol} AS {pcol},
                    {severity} AS severity,
                    {route_sel}
                    {effect} AS effect,
                    {advice} AS advice,
                    {extra_expr} AS additional_data
                FROM {s}.medicines m
                JOIN {s}.{schild} d ON d._dlt_parent_id = m._dlt_id
                WHERE d.{pcol} IS NOT NULL AND d.{pcol} <> ''
            ),
            src AS (
                SELECT
                    {pk_expr} AS {pk_col},
                    {med_uuid_sr} AS medicine_uuid,
                    sr.*,
                    md5(to_jsonb(sr)::text) AS row_hash
                FROM src_raw sr
            ),
            deleted AS (
                DELETE FROM {g}.{gtbl} tgt
                WHERE EXISTS (SELECT 1 FROM {s}.medicines m WHERE {med_uuid_m} = tgt.medicine_uuid)
                  AND NOT EXISTS (
                      SELECT 1 FROM src s WHERE s.medicine_uuid = tgt.medicine_uuid AND s.interaction_order = tgt.interaction_order
                  )
                RETURNING 1
            ),
            upserted AS (
                INSERT INTO {g}.{gtbl} (
                    {pk_col}, medicine_uuid, medicine_id, interaction_order, {pcol}, severity, {route_ins_col}effect, advice,
                    additional_data, row_hash, created_at, updated_at
                )
                SELECT
                    s.{pk_col}, s.medicine_uuid, s.medicine_id, s.interaction_order, s.{pcol}, s.severity, {route_sel_col}s.effect, s.advice,
                    s.additional_data, s.row_hash, NOW(), NOW()
                FROM src s
                ON CONFLICT (medicine_uuid, interaction_order) DO UPDATE SET
                    medicine_id = EXCLUDED.medicine_id,
                    {pcol} = EXCLUDED.{pcol},
                    severity = EXCLUDED.severity,
                    {route_upd}
                    effect = EXCLUDED.effect,
                    advice = EXCLUDED.advice,
                    additional_data = EXCLUDED.additional_data,
                    row_hash = EXCLUDED.row_hash,
                    updated_at = NOW()
                WHERE {g}.{gtbl}.row_hash IS DISTINCT FROM EXCLUDED.row_hash
                   OR {g}.{gtbl}.medicine_id IS DISTINCT FROM EXCLUDED.medicine_id
                RETURNING (xmax = 0) AS is_inserted
            )
            SELECT
                COALESCE((SELECT COUNT(*) FROM upserted WHERE is_inserted), 0),
                COALESCE((SELECT COUNT(*) FROM upserted WHERE NOT is_inserted), 0),
                (SELECT COUNT(*) FROM deleted)
            """
        ).format(
            order_expr=order_expr,
            pcol=sql.Identifier(primary_name_col),
            severity=_col_or_null(cols, "severity", alias="d"),
            route_sel=route_sel,
            route_ins_col=route_ins_col,
            route_sel_col=route_sel_col,
            route_upd=route_upd,
            effect=_col_or_null(cols, "effect", alias="d"),
            advice=_col_or_null(cols, "advice", alias="d"),
            extra_expr=extra_expr,
            pk_expr=pk_expr,
            med_uuid_sr=med_uuid_sr,
            med_uuid_m=med_uuid_m,
            pk_col=sql.Identifier(pk_col),
            s=sql.Identifier(silver_schema),
            schild=sql.Identifier(silver_child_table),
            g=sql.Identifier(gold_schema),
            gtbl=sql.Identifier(gold_table),
        )
    )
    return _collect_child_sync_counts(cur, gold_schema, gold_table)


def _safety_topic_sql(raw_key_expr: sql.Composable) -> sql.Composable:
    """Map raw safety keys and *Interaction columns to canonical topic labels."""
    return sql.SQL(
        """
        CASE lower(regexp_replace(btrim({k}), '[^a-zA-Z0-9]+', '_', 'g'))
            WHEN 'alcohol' THEN 'alcohol'
            WHEN 'alcoholinteraction' THEN 'alcohol'
            WHEN 'alcohol_interaction' THEN 'alcohol'
            WHEN 'pregnancy' THEN 'pregnancy'
            WHEN 'pregnancyinteraction' THEN 'pregnancy'
            WHEN 'pregnancy_interaction' THEN 'pregnancy'
            WHEN 'breast_feeding' THEN 'lactation'
            WHEN 'breastfeeding' THEN 'lactation'
            WHEN 'lactation' THEN 'lactation'
            WHEN 'lactationinteraction' THEN 'lactation'
            WHEN 'lactation_interaction' THEN 'lactation'
            WHEN 'driving' THEN 'driving'
            WHEN 'drivinginteraction' THEN 'driving'
            WHEN 'driving_interaction' THEN 'driving'
            WHEN 'kidney' THEN 'kidney'
            WHEN 'kidneyinteraction' THEN 'kidney'
            WHEN 'kidney_interaction' THEN 'kidney'
            WHEN 'liver' THEN 'liver'
            WHEN 'liverinteraction' THEN 'liver'
            WHEN 'liver_interaction' THEN 'liver'
            ELSE lower(btrim({k}))
        END
        """
    ).format(k=raw_key_expr)


def _safety_union_parts(med_cols: set[str], silver_schema: str) -> list[sql.Composable]:
    """Build SQL UNION ALL parts for normalized safety interactions from Silver."""
    parts: list[sql.Composable] = []

    if "safety_advise" in med_cols:
        parts.append(
            sql.SQL(
                """
                SELECT
                    m.medicine_id,
                    kv.key AS raw_key,
                    {topic_expr} AS topic,
                    CASE WHEN jsonb_typeof(kv.value) = 'object' THEN kv.value->>'status' END AS status,
                    CASE
                        WHEN jsonb_typeof(kv.value) = 'object' THEN kv.value->>'description'
                        WHEN jsonb_typeof(kv.value) = 'string' THEN kv.value #>> '{{}}'
                        ELSE kv.value::text
                    END AS description,
                    CASE
                        WHEN jsonb_typeof(kv.value) = 'object' THEN (kv.value - 'status' - 'description')
                        ELSE '{{}}'::jsonb
                    END AS additional_data,
                    1 AS source_priority
                FROM {s}.medicines m
                CROSS JOIN LATERAL jsonb_each(
                    CASE WHEN jsonb_typeof(m.safety_advise) = 'object' THEN m.safety_advise ELSE '{{}}'::jsonb END
                ) AS kv(key, value)
                """
            ).format(topic_expr=_safety_topic_sql(sql.SQL("kv.key")), s=sql.Identifier(silver_schema))
        )

    for orig_key, snake_col in _SAFETY_BASE_COLS:
        flat_status = f"{snake_col}__status"
        flat_desc = f"{snake_col}__description"
        topic_expr = _safety_topic_sql(sql.Literal(orig_key))
        if snake_col in med_cols:
            parts.append(
                sql.SQL(
                    """
                    SELECT
                        m.medicine_id,
                        {itype} AS raw_key,
                        {topic_expr} AS topic,
                        CASE WHEN jsonb_typeof(m.{scol}) = 'object' THEN m.{scol}->>'status' END AS status,
                        CASE
                            WHEN jsonb_typeof(m.{scol}) = 'object' THEN m.{scol}->>'description'
                            WHEN jsonb_typeof(m.{scol}) = 'string' THEN m.{scol} #>> '{{}}'
                            ELSE m.{scol}::text
                        END AS description,
                        CASE
                            WHEN jsonb_typeof(m.{scol}) = 'object' THEN (m.{scol} - 'status' - 'description')
                            ELSE '{{}}'::jsonb
                        END AS additional_data,
                        2 AS source_priority
                    FROM {s}.medicines m
                    WHERE m.{scol} IS NOT NULL AND m.{scol} <> 'null'::jsonb
                    """
                ).format(
                    itype=sql.Literal(orig_key),
                    topic_expr=topic_expr,
                    scol=sql.Identifier(snake_col),
                    s=sql.Identifier(silver_schema),
                )
            )
        elif flat_status in med_cols or flat_desc in med_cols:
            st_expr = sql.SQL("m.{}").format(sql.Identifier(flat_status)) if flat_status in med_cols else sql.SQL("NULL::TEXT")
            ds_expr = sql.SQL("m.{}").format(sql.Identifier(flat_desc)) if flat_desc in med_cols else sql.SQL("NULL::TEXT")
            parts.append(
                sql.SQL(
                    """
                    SELECT
                        m.medicine_id,
                        {itype} AS raw_key,
                        {topic_expr} AS topic,
                        {st_expr} AS status,
                        {ds_expr} AS description,
                        '{{}}'::jsonb AS additional_data,
                        2 AS source_priority
                    FROM {s}.medicines m
                    WHERE ({st_expr} IS NOT NULL OR {ds_expr} IS NOT NULL)
                    """
                ).format(
                    itype=sql.Literal(orig_key),
                    topic_expr=topic_expr,
                    st_expr=st_expr,
                    ds_expr=ds_expr,
                    s=sql.Identifier(silver_schema),
                )
            )
    return parts


def _sync_safety_interactions(cur, silver_schema: str, gold_schema: str) -> dict[str, int]:
    """Reconcile safety_advise and *Interaction fields into gold.medicine_safety_interactions."""
    med_cols = _get_columns(cur, silver_schema, "medicines")
    parts = _safety_union_parts(med_cols, silver_schema)
    if not parts:
        return {"inserted": 0, "updated": 0, "deleted": 0, "row_count": 0}

    union_sql = sql.SQL("\nUNION ALL\n").join(parts)
    pk_expr = _uuid_sql(sql.SQL("'safety:' || sr.medicine_id || ':' || sr.interaction_type"))
    med_uuid_sr = _med_uuid_sql("sr")
    med_uuid_m = _med_uuid_sql("m")

    cur.execute(
        sql.SQL(
            """
            WITH raw_safety AS (
                {union_sql}
            ),
            ranked AS (
                SELECT
                    medicine_id,
                    topic,
                    raw_key,
                    NULLIF(btrim(status), '') AS status,
                    NULLIF(btrim(description), '') AS description,
                    COALESCE(additional_data, '{{}}'::jsonb) AS additional_data,
                    ROW_NUMBER() OVER (
                        PARTITION BY medicine_id, topic
                        ORDER BY
                            (NULLIF(btrim(status), '') IS NOT NULL) DESC,
                            LENGTH(COALESCE(NULLIF(btrim(description), ''), '')) DESC,
                            (COALESCE(additional_data, '{{}}'::jsonb) <> '{{}}'::jsonb) DESC,
                            source_priority ASC,
                            raw_key ASC
                    ) AS rn
                FROM raw_safety
                WHERE topic IS NOT NULL AND topic <> ''
            ),
            merged_meta AS (
                SELECT
                    r.medicine_id,
                    r.topic,
                    jsonb_agg(DISTINCT r.raw_key ORDER BY r.raw_key) AS source_keys,
                    COALESCE(
                        jsonb_object_agg(kv.key, kv.value ORDER BY r.rn DESC) FILTER (WHERE kv.key IS NOT NULL),
                        '{{}}'::jsonb
                    ) AS merged_extras,
                    COALESCE(
                        jsonb_agg(
                            jsonb_build_object(
                                'raw_key', r.raw_key,
                                'status', r.status,
                                'description', r.description
                            )
                            ORDER BY r.raw_key
                        ) FILTER (
                            WHERE r.rn > 1
                              AND (
                                  (r.status IS NOT NULL AND r.status IS DISTINCT FROM p.status)
                                  OR (r.description IS NOT NULL AND r.description IS DISTINCT FROM p.description)
                              )
                        ),
                        '[]'::jsonb
                    ) AS alternate_variants
                FROM ranked r
                JOIN ranked p ON p.medicine_id = r.medicine_id AND p.topic = r.topic AND p.rn = 1
                LEFT JOIN LATERAL jsonb_each(r.additional_data) AS kv(key, value) ON TRUE
                GROUP BY r.medicine_id, r.topic
            ),
            dedup AS (
                SELECT
                    p.medicine_id,
                    p.topic AS interaction_type,
                    p.status,
                    p.description,
                    mm.merged_extras
                    || jsonb_build_object('source_keys', mm.source_keys)
                    || CASE
                           WHEN jsonb_array_length(mm.alternate_variants) > 0
                           THEN jsonb_build_object('alternate_variants', mm.alternate_variants)
                           ELSE '{{}}'::jsonb
                       END AS additional_data
                FROM ranked p
                JOIN merged_meta mm ON mm.medicine_id = p.medicine_id AND mm.topic = p.topic
                WHERE p.rn = 1
            ),
            src AS (
                SELECT
                    {pk_expr} AS interaction_id,
                    {med_uuid_sr} AS medicine_uuid,
                    sr.*,
                    md5(to_jsonb(sr)::text) AS row_hash
                FROM dedup sr
            ),
            deleted AS (
                DELETE FROM {g}.medicine_safety_interactions tgt
                WHERE EXISTS (SELECT 1 FROM {s}.medicines m WHERE {med_uuid_m} = tgt.medicine_uuid)
                  AND NOT EXISTS (
                      SELECT 1 FROM src s WHERE s.medicine_uuid = tgt.medicine_uuid AND s.interaction_type = tgt.interaction_type
                  )
                RETURNING 1
            ),
            upserted AS (
                INSERT INTO {g}.medicine_safety_interactions (
                    interaction_id, medicine_uuid, medicine_id, interaction_type, status, description, additional_data,
                    row_hash, created_at, updated_at
                )
                SELECT
                    s.interaction_id, s.medicine_uuid, s.medicine_id, s.interaction_type, s.status, s.description, s.additional_data,
                    s.row_hash, NOW(), NOW()
                FROM src s
                ON CONFLICT (medicine_uuid, interaction_type) DO UPDATE SET
                    medicine_id = EXCLUDED.medicine_id,
                    status = EXCLUDED.status,
                    description = EXCLUDED.description,
                    additional_data = EXCLUDED.additional_data,
                    row_hash = EXCLUDED.row_hash,
                    updated_at = NOW()
                WHERE {g}.medicine_safety_interactions.row_hash IS DISTINCT FROM EXCLUDED.row_hash
                   OR {g}.medicine_safety_interactions.medicine_id IS DISTINCT FROM EXCLUDED.medicine_id
                RETURNING (xmax = 0) AS is_inserted
            )
            SELECT
                COALESCE((SELECT COUNT(*) FROM upserted WHERE is_inserted), 0),
                COALESCE((SELECT COUNT(*) FROM upserted WHERE NOT is_inserted), 0),
                (SELECT COUNT(*) FROM deleted)
            """
        ).format(
            union_sql=union_sql,
            pk_expr=pk_expr,
            med_uuid_sr=med_uuid_sr,
            med_uuid_m=med_uuid_m,
            s=sql.Identifier(silver_schema),
            g=sql.Identifier(gold_schema),
        )
    )
    return _collect_child_sync_counts(cur, gold_schema, "medicine_safety_interactions")


def _images_union_parts(med_cols: set[str], img_cols: set[str], silver_schema: str) -> list[sql.Composable]:
    """Build SQL UNION ALL parts for Gold medicine_images from Silver."""
    has_primary = "product_image_url" in med_cols
    has_list = "_dlt_parent_id" in img_cols and "value" in img_cols
    parts: list[sql.Composable] = []
    if has_primary:
        parts.append(
            sql.SQL(
                """
                SELECT
                    m.medicine_id,
                    m.product_image_url AS image_url,
                    {s3_key} AS image_s3_key,
                    {storage_url} AS image_storage_url,
                    {local_path} AS local_image_path,
                    TRUE AS is_primary,
                    0::integer AS raw_order
                FROM {s}.medicines m
                WHERE m.product_image_url IS NOT NULL AND m.product_image_url <> ''
                """
            ).format(
                s3_key=_col_or_null(med_cols, "image_s3_key"),
                storage_url=_col_or_null(med_cols, "image_storage_url"),
                local_path=_col_or_null(med_cols, "local_image_path"),
                s=sql.Identifier(silver_schema),
            )
        )
    if has_list:
        order_expr = _list_order_expr(img_cols, "pi", offset=1)
        parts.append(
            sql.SQL(
                """
                SELECT
                    m.medicine_id,
                    pi.value AS image_url,
                    CASE WHEN {primary_match} THEN {s3_key} ELSE NULL::TEXT END AS image_s3_key,
                    CASE WHEN {primary_match} THEN {storage_url} ELSE NULL::TEXT END AS image_storage_url,
                    CASE WHEN {primary_match} THEN {local_path} ELSE NULL::TEXT END AS local_image_path,
                    ({primary_match}) AS is_primary,
                    {order_expr} AS raw_order
                FROM {s}.medicines m
                JOIN {s}.medicines__product_images pi ON pi._dlt_parent_id = m._dlt_id
                WHERE pi.value IS NOT NULL AND pi.value <> ''
                """
            ).format(
                primary_match=sql.SQL("m.product_image_url = pi.value") if has_primary else sql.SQL("FALSE"),
                s3_key=_col_or_null(med_cols, "image_s3_key"),
                storage_url=_col_or_null(med_cols, "image_storage_url"),
                local_path=_col_or_null(med_cols, "local_image_path"),
                order_expr=order_expr,
                s=sql.Identifier(silver_schema),
            )
        )
    return parts


def _sync_images(cur, silver_schema: str, gold_schema: str) -> dict[str, int]:
    """Combine product_image_url + product_images cleanly without duplicate URLs."""
    med_cols = _get_columns(cur, silver_schema, "medicines")
    img_cols = _get_columns(cur, silver_schema, "medicines__product_images")
    parts = _images_union_parts(med_cols, img_cols, silver_schema)
    if not parts:
        return {"inserted": 0, "updated": 0, "deleted": 0, "row_count": 0}

    union_sql = sql.SQL("\nUNION ALL\n").join(parts)
    pk_expr = _uuid_sql(sql.SQL("'img:' || sr.medicine_id || ':' || sr.image_url"))
    med_uuid_sr = _med_uuid_sql("sr")
    med_uuid_m = _med_uuid_sql("m")

    cur.execute(
        sql.SQL(
            """
            WITH raw_imgs AS (
                {union_sql}
            ),
            dedup AS (
                SELECT DISTINCT ON (medicine_id, image_url)
                    medicine_id,
                    image_url,
                    image_s3_key,
                    image_storage_url,
                    local_image_path,
                    is_primary,
                    raw_order
                FROM raw_imgs
                ORDER BY medicine_id, image_url, is_primary DESC, raw_order ASC
            ),
            ordered AS (
                SELECT
                    medicine_id,
                    image_url,
                    image_s3_key,
                    image_storage_url,
                    local_image_path,
                    is_primary,
                    (ROW_NUMBER() OVER (PARTITION BY medicine_id ORDER BY is_primary DESC, raw_order ASC, image_url ASC) - 1)::integer AS image_order
                FROM dedup
            ),
            src AS (
                SELECT
                    {pk_expr} AS image_id,
                    {med_uuid_sr} AS medicine_uuid,
                    sr.*,
                    md5(to_jsonb(sr)::text) AS row_hash
                FROM ordered sr
            ),
            deleted AS (
                DELETE FROM {g}.medicine_images tgt
                WHERE EXISTS (SELECT 1 FROM {s}.medicines m WHERE {med_uuid_m} = tgt.medicine_uuid)
                  AND NOT EXISTS (
                      SELECT 1 FROM src s WHERE s.medicine_uuid = tgt.medicine_uuid AND s.image_url = tgt.image_url
                  )
                RETURNING 1
            ),
            upserted AS (
                INSERT INTO {g}.medicine_images (
                    image_id, medicine_uuid, medicine_id, image_url, image_s3_key, image_storage_url, local_image_path,
                    is_primary, image_order, row_hash, created_at, updated_at
                )
                SELECT
                    s.image_id, s.medicine_uuid, s.medicine_id, s.image_url, s.image_s3_key, s.image_storage_url, s.local_image_path,
                    s.is_primary, s.image_order, s.row_hash, NOW(), NOW()
                FROM src s
                ON CONFLICT (medicine_uuid, image_url) DO UPDATE SET
                    medicine_id = EXCLUDED.medicine_id,
                    image_s3_key = EXCLUDED.image_s3_key,
                    image_storage_url = EXCLUDED.image_storage_url,
                    local_image_path = EXCLUDED.local_image_path,
                    is_primary = EXCLUDED.is_primary,
                    image_order = EXCLUDED.image_order,
                    row_hash = EXCLUDED.row_hash,
                    updated_at = NOW()
                WHERE {g}.medicine_images.row_hash IS DISTINCT FROM EXCLUDED.row_hash
                   OR {g}.medicine_images.medicine_id IS DISTINCT FROM EXCLUDED.medicine_id
                RETURNING (xmax = 0) AS is_inserted
            )
            SELECT
                COALESCE((SELECT COUNT(*) FROM upserted WHERE is_inserted), 0),
                COALESCE((SELECT COUNT(*) FROM upserted WHERE NOT is_inserted), 0),
                (SELECT COUNT(*) FROM deleted)
            """
        ).format(
            union_sql=union_sql,
            pk_expr=pk_expr,
            med_uuid_sr=med_uuid_sr,
            med_uuid_m=med_uuid_m,
            s=sql.Identifier(silver_schema),
            g=sql.Identifier(gold_schema),
        )
    )
    return _collect_child_sync_counts(cur, gold_schema, "medicine_images")


def _parties_union_parts(med_cols: set[str], silver_schema: str) -> list[sql.Composable]:
    """Build SQL UNION ALL parts for Gold medicine_parties from Silver."""
    parts: list[sql.Composable] = []

    if {"manufacturers", "manufacturer_id", "manufacturer_address", "manufacturer_pincode"} & med_cols:
        parts.append(
            sql.SQL(
                """
                SELECT
                    m.medicine_id,
                    'manufacturer'::text AS party_role,
                    {name} AS party_name,
                    {ext_id} AS party_external_id,
                    {addr} AS address,
                    {pin} AS pincode
                FROM {s}.medicines m
                WHERE COALESCE({name}, {ext_id}, {addr}, {pin}) IS NOT NULL
                """
            ).format(
                name=_col_or_null(med_cols, "manufacturers"),
                ext_id=_col_or_null(med_cols, "manufacturer_id"),
                addr=_col_or_null(med_cols, "manufacturer_address"),
                pin=_col_or_null(med_cols, "manufacturer_pincode"),
                s=sql.Identifier(silver_schema),
            )
        )

    if {"marketer_name", "marketer_address", "marketer_pincode"} & med_cols:
        parts.append(
            sql.SQL(
                """
                SELECT
                    m.medicine_id,
                    'marketer'::text AS party_role,
                    {name} AS party_name,
                    NULL::TEXT AS party_external_id,
                    {addr} AS address,
                    {pin} AS pincode
                FROM {s}.medicines m
                WHERE COALESCE({name}, {addr}, {pin}) IS NOT NULL
                """
            ).format(
                name=_col_or_null(med_cols, "marketer_name"),
                addr=_col_or_null(med_cols, "marketer_address"),
                pin=_col_or_null(med_cols, "marketer_pincode"),
                s=sql.Identifier(silver_schema),
            )
        )
    return parts


def _sync_parties(cur, silver_schema: str, gold_schema: str) -> dict[str, int]:
    """Sync role-based manufacturer and marketer rows into gold.medicine_parties."""
    med_cols = _get_columns(cur, silver_schema, "medicines")
    parts = _parties_union_parts(med_cols, silver_schema)
    if not parts:
        return {"inserted": 0, "updated": 0, "deleted": 0, "row_count": 0}

    union_sql = sql.SQL("\nUNION ALL\n").join(parts)
    pk_expr = _uuid_sql(sql.SQL("'party:' || sr.medicine_id || ':' || sr.party_role"))
    med_uuid_sr = _med_uuid_sql("sr")
    med_uuid_m = _med_uuid_sql("m")

    cur.execute(
        sql.SQL(
            """
            WITH src_raw AS (
                {union_sql}
            ),
            src AS (
                SELECT
                    {pk_expr} AS party_id,
                    {med_uuid_sr} AS medicine_uuid,
                    sr.*,
                    md5(to_jsonb(sr)::text) AS row_hash
                FROM src_raw sr
            ),
            deleted AS (
                DELETE FROM {g}.medicine_parties tgt
                WHERE EXISTS (SELECT 1 FROM {s}.medicines m WHERE {med_uuid_m} = tgt.medicine_uuid)
                  AND NOT EXISTS (
                      SELECT 1 FROM src s WHERE s.medicine_uuid = tgt.medicine_uuid AND s.party_role = tgt.party_role
                  )
                RETURNING 1
            ),
            upserted AS (
                INSERT INTO {g}.medicine_parties (
                    party_id, medicine_uuid, medicine_id, party_role, party_name, party_external_id, address, pincode,
                    row_hash, created_at, updated_at
                )
                SELECT
                    s.party_id, s.medicine_uuid, s.medicine_id, s.party_role, s.party_name, s.party_external_id, s.address, s.pincode,
                    s.row_hash, NOW(), NOW()
                FROM src s
                ON CONFLICT (medicine_uuid, party_role) DO UPDATE SET
                    medicine_id = EXCLUDED.medicine_id,
                    party_name = EXCLUDED.party_name,
                    party_external_id = EXCLUDED.party_external_id,
                    address = EXCLUDED.address,
                    pincode = EXCLUDED.pincode,
                    row_hash = EXCLUDED.row_hash,
                    updated_at = NOW()
                WHERE {g}.medicine_parties.row_hash IS DISTINCT FROM EXCLUDED.row_hash
                   OR {g}.medicine_parties.medicine_id IS DISTINCT FROM EXCLUDED.medicine_id
                RETURNING (xmax = 0) AS is_inserted
            )
            SELECT
                COALESCE((SELECT COUNT(*) FROM upserted WHERE is_inserted), 0),
                COALESCE((SELECT COUNT(*) FROM upserted WHERE NOT is_inserted), 0),
                (SELECT COUNT(*) FROM deleted)
            """
        ).format(
            union_sql=union_sql,
            pk_expr=pk_expr,
            med_uuid_sr=med_uuid_sr,
            med_uuid_m=med_uuid_m,
            s=sql.Identifier(silver_schema),
            g=sql.Identifier(gold_schema),
        )
    )
    return _collect_child_sync_counts(cur, gold_schema, "medicine_parties")


def sync_gold_child_tables(
    dsn: str,
    silver_schema: str = "pharma",
    gold_schema: str = "gold",
) -> dict[str, Any]:
    """Reconcile all 9 normalized Gold child tables atomically using bulk SQL operations."""
    apply_migrations(dsn=dsn, gold_schema=gold_schema)

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            summary = {
                "medicine_ingredients": _sync_ingredients(cur, silver_schema, gold_schema),
                "medicine_uses": _sync_simple_text_child(
                    cur,
                    silver_schema=silver_schema,
                    gold_schema=gold_schema,
                    silver_child_table="medicines__use_of",
                    silver_scalar_col="use_of",
                    gold_table="medicine_uses",
                    pk_col="use_id",
                    order_col="use_order",
                    text_col="use_text",
                    uid_prefix="use",
                ),
                "medicine_warnings": _sync_simple_text_child(
                    cur,
                    silver_schema=silver_schema,
                    gold_schema=gold_schema,
                    silver_child_table="medicines__warnings_and_precautions",
                    silver_scalar_col="warnings_and_precautions",
                    gold_table="medicine_warnings",
                    pk_col="warning_id",
                    order_col="warning_order",
                    text_col="warning_text",
                    uid_prefix="warn",
                ),
                "medicine_side_effects": _sync_simple_text_child(
                    cur,
                    silver_schema=silver_schema,
                    gold_schema=gold_schema,
                    silver_child_table="medicines__common_side_effect",
                    silver_scalar_col="common_side_effect",
                    gold_table="medicine_side_effects",
                    pk_col="side_effect_id",
                    order_col="side_effect_order",
                    text_col="side_effect_text",
                    uid_prefix="se",
                ),
                "medicine_drug_interactions": _sync_dict_interaction_child(
                    cur,
                    silver_schema=silver_schema,
                    gold_schema=gold_schema,
                    silver_child_table="medicines__drug_drug_interactions",
                    gold_table="medicine_drug_interactions",
                    pk_col="drug_interaction_id",
                    primary_name_col="drug",
                    uid_prefix="ddi",
                ),
                "medicine_food_interactions": _sync_dict_interaction_child(
                    cur,
                    silver_schema=silver_schema,
                    gold_schema=gold_schema,
                    silver_child_table="medicines__food_interactions",
                    gold_table="medicine_food_interactions",
                    pk_col="food_interaction_id",
                    primary_name_col="factor",
                    uid_prefix="food",
                ),
                "medicine_safety_interactions": _sync_safety_interactions(cur, silver_schema, gold_schema),
                "medicine_images": _sync_images(cur, silver_schema, gold_schema),
                "medicine_parties": _sync_parties(cur, silver_schema, gold_schema),
            }
        conn.commit()

    return {"schema": gold_schema, "tables": summary}


def sync_all_gold_tables(
    dsn: str,
    silver_schema: str = "pharma",
    gold_schema: str = "gold",
    confirm_silver_complete: bool = False,
    min_silver_rows: int = 1,
) -> dict[str, Any]:
    """Run parent + all 9 child Gold table incremental syncs cleanly."""
    med_res = sync_gold_medicines(
        dsn=dsn,
        silver_schema=silver_schema,
        gold_schema=gold_schema,
        confirm_silver_complete=confirm_silver_complete,
        min_silver_rows=min_silver_rows,
    )
    child_res = sync_gold_child_tables(
        dsn=dsn,
        silver_schema=silver_schema,
        gold_schema=gold_schema,
    )
    return {"medicines": med_res, "children": child_res}


def check_gold_integrity(
    dsn: str,
    silver_schema: str = "pharma",
    gold_schema: str = "gold",
    max_salt_null_rate: float = 0.10,
    max_non_generic_mrp_null_rate: float = 0.15,
) -> dict[str, Any]:
    """Validate all 10 normalized Gold business tables, Silver row match, null rates, UUIDs, and price > 0."""
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = %s AND table_type = 'BASE TABLE'
                """,
                (gold_schema,),
            )
            found_tables = {row[0] for row in cur.fetchall() if row[0] != "schema_migrations"}

            cur.execute(
                sql.SQL("SELECT COUNT(*), COUNT(DISTINCT medicine_id) FROM {}.medicines").format(
                    sql.Identifier(silver_schema)
                )
            )
            silver_count, silver_distinct_ids = cur.fetchone()

            cur.execute(
                sql.SQL(
                    """
                    SELECT
                        COUNT(*) AS gold_count,
                        COUNT(DISTINCT medicine_id) AS distinct_ids,
                        COUNT(*) FILTER (WHERE medicine_uuid IS NULL) AS null_uuid,
                        COUNT(*) FILTER (WHERE medicine_name IS NULL OR medicine_name = '') AS null_name,
                        COUNT(*) FILTER (WHERE source_url IS NULL OR source_url = '') AS null_url,
                        COUNT(*) FILTER (WHERE salt_composition IS NULL OR salt_composition = '') AS null_salt,
                        COUNT(*) FILTER (WHERE medicine_type <> 'generic') AS non_generic_count,
                        COUNT(*) FILTER (WHERE medicine_type <> 'generic' AND mrp IS NULL) AS non_generic_null_mrp,
                        COUNT(*) FILTER (WHERE mrp IS NOT NULL AND mrp <= 0) AS bad_mrp_count,
                        COUNT(*) FILTER (WHERE price_per_unit IS NOT NULL AND price_per_unit <= 0) AS bad_ppu_count,
                        COUNT(*) FILTER (WHERE updated_at IS NULL) AS missing_updated_at
                    FROM {}.medicines
                    """
                ).format(sql.Identifier(gold_schema))
            )
            (
                gold_count,
                distinct_ids,
                null_uuid,
                null_name,
                null_url,
                null_salt,
                non_generic_count,
                non_generic_null_mrp,
                bad_mrp_count,
                bad_ppu_count,
                missing_updated_at,
            ) = cur.fetchone()

    violations: list[str] = []
    missing_tables = sorted(set(GOLD_BUSINESS_TABLES) - found_tables)
    extra_tables = sorted(found_tables - set(GOLD_BUSINESS_TABLES) - GOLD_V2_BUSINESS_TABLES)
    if missing_tables:
        violations.append(f"Missing Gold tables: {missing_tables}")
    if extra_tables:
        violations.append(f"Unexpected extra Gold base tables (expected exactly 10): {extra_tables}")
    if gold_count == 0:
        violations.append("gold.medicines is empty (gold_count=0)")
    if gold_count != silver_count:
        violations.append(f"Row count mismatch: gold={gold_count} vs silver={silver_count}")
    if gold_count != distinct_ids:
        violations.append(f"Duplicate medicine_id rows: count={gold_count}, distinct={distinct_ids}")
    if null_uuid > 0:
        violations.append(f"Found {null_uuid} records with medicine_uuid IS NULL")

    name_null_rate = (null_name / gold_count) if gold_count else 1.0
    url_null_rate = (null_url / gold_count) if gold_count else 1.0
    salt_null_rate = (null_salt / gold_count) if gold_count else 1.0
    mrp_null_rate = (non_generic_null_mrp / non_generic_count) if non_generic_count else 0.0

    if name_null_rate > 0.0:
        violations.append(f"medicine_name null/empty rate {name_null_rate:.2%} > 0%")
    if url_null_rate > 0.0:
        violations.append(f"source_url null/empty rate {url_null_rate:.2%} > 0%")
    if salt_null_rate > max_salt_null_rate:
        violations.append(f"salt_composition null rate {salt_null_rate:.2%} > {max_salt_null_rate:.0%}")
    if mrp_null_rate > max_non_generic_mrp_null_rate:
        violations.append(
            f"non-generic mrp null rate {mrp_null_rate:.2%} > {max_non_generic_mrp_null_rate:.0%}"
        )
    if bad_mrp_count > 0:
        violations.append(f"Found {bad_mrp_count} records with mrp <= 0")
    if bad_ppu_count > 0:
        violations.append(f"Found {bad_ppu_count} records with price_per_unit <= 0")
    if missing_updated_at > 0:
        violations.append(f"Found {missing_updated_at} records with updated_at IS NULL")

    return {
        "passed": len(violations) == 0,
        "violations": violations,
        "business_table_count": len(found_tables),
        "silver_count": silver_count,
        "silver_distinct_ids": silver_distinct_ids,
        "gold_count": gold_count,
        "distinct_medicine_ids": distinct_ids,
        "null_rates": {
            "medicine_name": round(name_null_rate, 6),
            "source_url": round(url_null_rate, 6),
            "salt_composition": round(salt_null_rate, 6),
            "non_generic_mrp": round(mrp_null_rate, 6),
        },
        "bad_mrp_count": bad_mrp_count,
        "bad_price_per_unit_count": bad_ppu_count,
        "missing_updated_at": missing_updated_at,
    }


def check_gold_child_integrity(
    dsn: str,
    silver_schema: str = "pharma",
    gold_schema: str = "gold",
) -> dict[str, Any]:
    """Validate Gold child list counts/order vs Silver and safety topic uniqueness."""
    violations: list[str] = []
    child_checks: dict[str, dict[str, int]] = {}
    dup_topics = 0

    ordered_specs = (
        ("medicine_uses", "medicines__use_of", "use_order", "use_text", "value"),
        ("medicine_warnings", "medicines__warnings_and_precautions", "warning_order", "warning_text", "value"),
        ("medicine_side_effects", "medicines__common_side_effect", "side_effect_order", "side_effect_text", "value"),
        ("medicine_ingredients", "medicines__ingredients", "ingredient_order", "ingredient_name", "ingredient_name"),
        ("medicine_drug_interactions", "medicines__drug_drug_interactions", "interaction_order", "drug", "drug"),
        ("medicine_food_interactions", "medicines__food_interactions", "interaction_order", "factor", "factor"),
    )

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = %s AND table_type = 'BASE TABLE'
                """,
                (gold_schema,),
            )
            found_tables = {row[0] for row in cur.fetchall() if row[0] != "schema_migrations"}

            for gtbl, stbl, gorder, glbl, slbl in ordered_specs:
                if gtbl not in found_tables:
                    continue
                scols = _get_columns(cur, silver_schema, stbl)
                if "_dlt_parent_id" not in scols or slbl not in scols:
                    continue
                cur.execute(
                    sql.SQL(
                        """
                        SELECT
                            (
                                SELECT COUNT(*)
                                FROM {s}.medicines m
                                JOIN {s}.{stbl} c ON c._dlt_parent_id = m._dlt_id
                                WHERE c.{slbl} IS NOT NULL AND c.{slbl} <> ''
                            ) AS silver_child_cnt,
                            (
                                SELECT COUNT(*) FROM {g}.{gtbl}
                            ) AS gold_child_cnt
                        """
                    ).format(
                        s=sql.Identifier(silver_schema),
                        stbl=sql.Identifier(stbl),
                        slbl=sql.Identifier(slbl),
                        g=sql.Identifier(gold_schema),
                        gtbl=sql.Identifier(gtbl),
                    )
                )
                s_cnt, g_cnt = cur.fetchone()
                if s_cnt != g_cnt:
                    violations.append(f"Child count mismatch for {gtbl}: gold={g_cnt} vs silver={s_cnt}")

                order_expr = _list_order_expr(scols, "c")
                cur.execute(
                    sql.SQL(
                        """
                        WITH s_raw AS (
                            SELECT
                                m.medicine_id,
                                {order_expr} AS ord,
                                c.{slbl} AS lbl
                            FROM {s}.medicines m
                            JOIN {s}.{stbl} c ON c._dlt_parent_id = m._dlt_id
                            WHERE c.{slbl} IS NOT NULL AND c.{slbl} <> ''
                        ),
                        s_ord AS (
                            SELECT
                                medicine_id,
                                ROW_NUMBER() OVER (PARTITION BY medicine_id ORDER BY ord) AS pos,
                                lbl
                            FROM s_raw
                        ),
                        g_ord AS (
                            SELECT
                                gm.medicine_id,
                                ROW_NUMBER() OVER (PARTITION BY gm.medicine_id ORDER BY g.{gorder}) AS pos,
                                g.{glbl} AS lbl
                            FROM {g}.{gtbl} g
                            JOIN {g}.medicines gm ON gm.medicine_uuid = g.medicine_uuid
                            WHERE EXISTS (SELECT 1 FROM {s}.medicines m WHERE m.medicine_id = gm.medicine_id)
                        )
                        SELECT COUNT(*) AS order_mismatch_cnt
                        FROM s_ord s
                        FULL OUTER JOIN g_ord g ON g.medicine_id = s.medicine_id AND g.pos = s.pos
                        WHERE s.lbl IS DISTINCT FROM g.lbl
                        """
                    ).format(
                        order_expr=order_expr,
                        slbl=sql.Identifier(slbl),
                        s=sql.Identifier(silver_schema),
                        stbl=sql.Identifier(stbl),
                        gorder=sql.Identifier(gorder),
                        glbl=sql.Identifier(glbl),
                        g=sql.Identifier(gold_schema),
                        gtbl=sql.Identifier(gtbl),
                    )
                )
                order_mismatches = int(cur.fetchone()[0])
                if order_mismatches > 0:
                    violations.append(
                        f"List order mismatch in {gtbl}: {order_mismatches} positions differ from {stbl}"
                    )
                child_checks[gtbl] = {
                    "silver_count": int(s_cnt),
                    "gold_count": int(g_cnt),
                    "order_mismatches": order_mismatches,
                }

            if "medicine_safety_interactions" in found_tables:
                cur.execute(
                    sql.SQL(
                        """
                        SELECT COUNT(*) AS dup_safety_topics
                        FROM (
                            SELECT medicine_uuid, {topic_expr} AS canonical_topic
                            FROM {g}.medicine_safety_interactions
                            GROUP BY medicine_uuid, {topic_expr}
                            HAVING COUNT(*) > 1
                        ) dup
                        """
                    ).format(
                        topic_expr=_safety_topic_sql(sql.SQL("interaction_type")),
                        g=sql.Identifier(gold_schema),
                    )
                )
                dup_topics = int(cur.fetchone()[0])
                if dup_topics > 0:
                    violations.append(
                        f"Duplicate canonical (medicine_uuid, topic) in medicine_safety_interactions: {dup_topics}"
                    )

    return {
        "passed": len(violations) == 0,
        "violations": violations,
        "child_checks": child_checks,
        "duplicate_safety_topics": dup_topics,
    }


def main() -> None:
    """CLI entry point to run Gold schema migrations, incremental sync across 10 tables, and checks."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Incrementally sync all 10 normalized Gold tables from Silver.")
    parser.add_argument("--pg-dsn", default=os.getenv("DATABASE_URL") or os.getenv("DESTINATION__POSTGRES__CREDENTIALS"))
    parser.add_argument("--silver-schema", default="pharma")
    parser.add_argument("--gold-schema", default="gold")
    parser.add_argument("--api-role", default=DEFAULT_API_READONLY_ROLE)
    parser.add_argument("--api-role-password", default=os.getenv("API_DB_PASSWORD"))
    parser.add_argument(
        "--confirm-silver-complete",
        action="store_true",
        help="Confirm Silver is a full snapshot before pruning deleted medicines in Gold.",
    )
    parser.add_argument("--min-silver-rows", type=int, default=1)
    args = parser.parse_args()

    if not args.pg_dsn:
        raise SystemExit("Missing Postgres DSN: set DATABASE_URL in .env or pass --pg-dsn.")

    sync_res = sync_all_gold_tables(
        dsn=args.pg_dsn,
        silver_schema=args.silver_schema,
        gold_schema=args.gold_schema,
        confirm_silver_complete=args.confirm_silver_complete,
        min_silver_rows=args.min_silver_rows,
    )
    role_res = ensure_api_readonly_role(
        dsn=args.pg_dsn,
        role_name=args.api_role,
        password=args.api_role_password,
        gold_schema=args.gold_schema,
        silver_schema=args.silver_schema,
    )
    check_res = check_gold_integrity(
        dsn=args.pg_dsn,
        silver_schema=args.silver_schema,
        gold_schema=args.gold_schema,
    )
    child_check_res = check_gold_child_integrity(
        dsn=args.pg_dsn,
        silver_schema=args.silver_schema,
        gold_schema=args.gold_schema,
    )
    logger.info(
        "Synced Gold: %s | role=%s | integrity=%s | child_integrity=%s",
        sync_res,
        role_res,
        check_res,
        child_check_res,
    )
    if not check_res["passed"] or not child_check_res["passed"]:
        raise SystemExit(
            f"Gold quality check failed: {check_res['violations'] + child_check_res['violations']}"
        )


if __name__ == "__main__":
    main()
