"""API-ready Gold PostgreSQL queries over normalized Gold tables and compatibility views."""

from __future__ import annotations

import base64
from decimal import Decimal
import json
from typing import Any

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from silver.normalization.normalize import compute_strength_mg, normalize_strength_unit


def encode_cursor(medicine_name: str, medicine_id: str) -> str:
    """Encode a keyset cursor token for deterministic (medicine_name, medicine_id) pagination."""
    payload = json.dumps({"n": medicine_name, "id": medicine_id}, separators=(",", ":"))
    return base64.urlsafe_b64encode(payload.encode("utf-8")).decode("ascii")


def decode_cursor(cursor: str) -> tuple[str, str]:
    """Decode a keyset cursor token into (medicine_name, medicine_id)."""
    raw = base64.urlsafe_b64decode(cursor.encode("ascii")).decode("utf-8")
    obj = json.loads(raw)
    if not isinstance(obj, dict) or "n" not in obj or "id" not in obj:
        raise ValueError("Invalid pagination cursor.")
    return str(obj["n"]), str(obj["id"])


def search_medicines(
    dsn: str,
    query: str | None = None,
    medicine_type: str | None = None,
    availability_status: str | None = None,
    prescription_required: bool | None = None,
    limit: int = 25,
    offset: int = 0,
    cursor: str | None = None,
    gold_schema: str = "gold",
) -> dict[str, Any]:
    """Search normalized gold.medicines using pg_trgm indexes with keyset or offset pagination."""
    bounded_limit = max(1, min(int(limit), 100))
    bounded_offset = max(0, int(offset))

    filters: list[sql.Composable] = []
    params: list[Any] = []
    q_clean = (query or "").strip()

    if medicine_type:
        filters.append(sql.SQL("m.medicine_type = %s"))
        params.append(medicine_type)
    if availability_status:
        filters.append(sql.SQL("m.availability_status = %s"))
        params.append(availability_status)
    if prescription_required is not None:
        filters.append(sql.SQL("m.prescription_required = %s"))
        params.append(prescription_required)

    if q_clean:
        like_pat = f"%{q_clean}%"
        filters.append(
            sql.SQL(
                """
                (
                    m.medicine_name %% %s
                    OR COALESCE(m.salt_composition, '') %% %s
                    OR COALESCE(m.generic_name, '') %% %s
                    OR m.medicine_name ILIKE %s
                    OR COALESCE(m.salt_composition, '') ILIKE %s
                )
                """
            )
        )
        params.extend([q_clean, q_clean, q_clean, like_pat, like_pat])

    if cursor and not q_clean:
        after_name, after_id = decode_cursor(cursor)
        filters.append(sql.SQL("(m.medicine_name, m.medicine_id) > (%s, %s)"))
        params.extend([after_name, after_id])

    where_clause = sql.SQL("WHERE ") + sql.SQL(" AND ").join(filters) if filters else sql.SQL("")

    if q_clean:
        order_clause = sql.SQL(
            """
            ORDER BY
                GREATEST(
                    similarity(m.medicine_name, %s),
                    COALESCE(similarity(m.salt_composition, %s), 0),
                    COALESCE(similarity(m.generic_name, %s), 0)
                ) DESC,
                m.medicine_name ASC,
                m.medicine_id ASC
            """
        )
        order_params: list[Any] = [q_clean, q_clean, q_clean]
    else:
        order_clause = sql.SQL("ORDER BY m.medicine_name ASC, m.medicine_id ASC")
        order_params = []

    offset_clause = sql.SQL("") if (cursor and not q_clean) else sql.SQL("OFFSET %s")
    tail_params = [bounded_limit + 1] if (cursor and not q_clean) else [bounded_limit + 1, bounded_offset]

    stmt = sql.SQL(
        """
        SELECT
            m.medicine_id,
            m.medicine_uuid,
            m.medicine_name,
            m.generic_name,
            m.brand_name,
            m.medicine_type,
            m.dosage_form,
            m.strength,
            m.salt_composition,
            m.prescription_required,
            mfr.party_name AS manufacturers,
            m.pack_quantity,
            m.pack_unit,
            m.mrp,
            m.price_currency,
            m.price_per_unit,
            m.availability_status,
            img.image_url,
            img.image_s3_key,
            img.image_storage_url,
            m.source_url,
            m.source_last_updated,
            m.extracted_at,
            m.created_at,
            m.updated_at
        FROM {g}.medicines m
        LEFT JOIN LATERAL (
            SELECT mi.image_url, mi.image_s3_key, mi.image_storage_url
            FROM {g}.medicine_images mi
            WHERE mi.medicine_uuid = m.medicine_uuid
            ORDER BY mi.is_primary DESC, mi.image_order ASC
            LIMIT 1
        ) img ON TRUE
        LEFT JOIN {g}.medicine_parties mfr
            ON mfr.medicine_uuid = m.medicine_uuid AND mfr.party_role = 'manufacturer'
        {where_clause}
        {order_clause}
        LIMIT %s
        {offset_clause}
        """
    ).format(
        g=sql.Identifier(gold_schema),
        where_clause=where_clause,
        order_clause=order_clause,
        offset_clause=offset_clause,
    )

    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(stmt, params + order_params + tail_params)
            rows = cur.fetchall()

    has_more = len(rows) > bounded_limit
    items = rows[:bounded_limit]
    next_cursor = None
    if has_more and items and not q_clean:
        last = items[-1]
        next_cursor = encode_cursor(last["medicine_name"], last["medicine_id"])

    return {
        "items": items,
        "limit": bounded_limit,
        "offset": 0 if (cursor and not q_clean) else bounded_offset,
        "has_more": has_more,
        "next_cursor": next_cursor,
    }


def get_medicine_by_id(
    dsn: str,
    medicine_id: str,
    gold_schema: str = "gold",
) -> dict[str, Any] | None:
    """Fetch full joined medicine record via gold.api_medicines view by medicine_id."""
    stmt = sql.SQL("SELECT * FROM {g}.api_medicines WHERE medicine_id = %s").format(
        g=sql.Identifier(gold_schema)
    )
    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(stmt, (medicine_id,))
            return cur.fetchone()


def get_medicine_by_uuid(
    dsn: str,
    medicine_uuid: str,
    gold_schema: str = "gold",
) -> dict[str, Any] | None:
    """Fetch full joined medicine record via gold.api_medicines view by medicine_uuid."""
    stmt = sql.SQL("SELECT * FROM {g}.api_medicines WHERE medicine_uuid = %s::uuid").format(
        g=sql.Identifier(gold_schema)
    )
    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(stmt, (medicine_uuid,))
            return cur.fetchone()


def get_substitutes(
    dsn: str,
    salt_composition: str,
    limit: int = 25,
    offset: int = 0,
    gold_schema: str = "gold",
) -> dict[str, Any]:
    """Fetch paginated cheaper/alternative brands for a salt_composition sorted by unit price."""
    bounded_limit = max(1, min(int(limit), 100))
    bounded_offset = max(0, int(offset))

    stmt = sql.SQL(
        """
        SELECT
            salt_composition,
            medicine_id,
            medicine_uuid,
            medicine_name,
            generic_name,
            dosage_form,
            prescription_required,
            manufacturers,
            pack_quantity,
            pack_unit,
            mrp,
            price_per_unit,
            availability_status,
            image_url,
            image_storage_url,
            source_url,
            created_at,
            updated_at
        FROM {g}.medicine_substitutes
        WHERE salt_composition = %s
        ORDER BY price_per_unit ASC NULLS LAST, mrp ASC NULLS LAST, medicine_id ASC
        LIMIT %s OFFSET %s
        """
    ).format(g=sql.Identifier(gold_schema))

    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(stmt, (salt_composition, bounded_limit + 1, bounded_offset))
            rows = cur.fetchall()

    has_more = len(rows) > bounded_limit
    return {
        "items": rows[:bounded_limit],
        "limit": bounded_limit,
        "offset": bounded_offset,
        "has_more": has_more,
    }


def search_medicines_by_ingredient(
    dsn: str,
    ingredient_name: str,
    *,
    strength: Decimal | None = None,
    min_strength: Decimal | None = None,
    max_strength: Decimal | None = None,
    lt_strength: Decimal | None = None,
    gt_strength: Decimal | None = None,
    unit: str | None = None,
    limit: int = 25,
    offset: int = 0,
    gold_schema: str = "gold",
) -> dict[str, Any]:
    """Search Gold medicines by individual salt name and unit-aware numeric strength bounds."""
    bounded_limit = max(1, min(int(limit), 100))
    bounded_offset = max(0, int(offset))
    term = ingredient_name.strip()

    filters: list[sql.Composable] = [
        sql.SQL("(i.ingredient_name ILIKE %s OR COALESCE(i.ingredient_slug, '') ILIKE %s)")
    ]
    params: list[Any] = [f"%{term}%", f"%{term}%"]

    norm_unit = normalize_strength_unit(unit) if unit else None
    mass_factor = compute_strength_mg(Decimal("1"), norm_unit) if norm_unit else None
    comparisons = [
        (strength, "="),
        (min_strength, ">="),
        (max_strength, "<="),
        (lt_strength, "<"),
        (gt_strength, ">"),
    ]
    has_numeric = any(val is not None for val, _ in comparisons)

    if has_numeric and mass_factor is not None:
        for val, op in comparisons:
            if val is not None:
                filters.append(sql.SQL("i.strength_mg IS NOT NULL AND i.strength_mg ") + sql.SQL(op) + sql.SQL(" %s"))
                params.append(val * mass_factor)
    else:
        if norm_unit:
            filters.append(sql.SQL("LOWER(COALESCE(i.strength_unit, '')) = %s"))
            params.append(norm_unit)
        for val, op in comparisons:
            if val is not None:
                filters.append(sql.SQL("i.strength_value IS NOT NULL AND i.strength_value ") + sql.SQL(op) + sql.SQL(" %s"))
                params.append(val)

    stmt = sql.SQL(
        """
        SELECT DISTINCT
            m.medicine_id, m.medicine_uuid, m.medicine_name, m.salt_composition,
            m.dosage_form, m.mrp, m.price_per_unit, m.availability_status,
            i.ingredient_name, i.ingredient_strength_raw, i.strength_value, i.strength_unit, i.strength_mg
        FROM {g}.medicine_ingredients i
        JOIN {g}.medicines m ON m.medicine_uuid = i.medicine_uuid
        WHERE {where_sql}
        ORDER BY m.medicine_name ASC, m.medicine_id ASC
        LIMIT %s OFFSET %s
        """
    ).format(g=sql.Identifier(gold_schema), where_sql=sql.SQL(" AND ").join(filters))

    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(stmt, params + [bounded_limit + 1, bounded_offset])
            rows = cur.fetchall()

    has_more = len(rows) > bounded_limit
    return {
        "items": rows[:bounded_limit],
        "limit": bounded_limit,
        "offset": bounded_offset,
        "has_more": has_more,
    }
