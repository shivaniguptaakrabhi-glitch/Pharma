"""Stream ABDM/CDCI records from PostgreSQL `abdm.*` into Silver-compatible dicts."""

from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Any, Iterator

import psycopg

_ABDM_QUERY = """
SELECT
    b.id::text                                              AS brand_id,
    b.name                                                  AS brand_name,
    b.product_id::text                                      AS product_id,
    b.supplier_id::text                                     AS supplier_id,
    s.name                                                  AS supplier_name,
    s.country                                               AS supplier_country,
    b.generic_id::text                                      AS generic_id,
    g.name                                                  AS generic_name,
    df.name                                                 AS dosage_form,
    g.therapeutic_role                                      AS therapeutic_role,
    g.indication                                            AS indication,
    g.contraindication                                      AS contraindication,
    g.classification                                        AS classification,
    b.license_number                                        AS license_number,
    b.license_status                                        AS license_status,
    b.excipient                                             AS excipient,
    COALESCE(b.last_updated_on, g.last_updated_on)          AS last_updated_on,
    COALESCE(
        string_agg(DISTINCT sub.name, ' + ') FILTER (WHERE sub.name IS NOT NULL),
        ''
    )                                                       AS salt_composition,
    COALESCE(
        array_agg(DISTINCT sub.id::text) FILTER (WHERE sub.id IS NOT NULL),
        ARRAY[]::text[]
    )                                                       AS snomed_sctids,
    COALESCE(
        string_agg(DISTINCT r.name, ', ') FILTER (WHERE r.name IS NOT NULL),
        ''
    )                                                       AS routes
FROM {schema}.brand b
LEFT JOIN {schema}.generic g               ON g.id = b.generic_id
LEFT JOIN {schema}.dose_form df            ON df.id = g.dose_form_id
LEFT JOIN {schema}.supplier s              ON s.id = b.supplier_id
LEFT JOIN {schema}.generic_substance gs    ON gs.generic_id = g.id
LEFT JOIN {schema}.substance sub           ON sub.id = gs.substance_id
LEFT JOIN {schema}.generic_route gr        ON gr.generic_id = g.id
LEFT JOIN {schema}.route_of_administration r ON r.id = gr.route_id
GROUP BY
    b.id, b.name, b.product_id, b.supplier_id, s.name, s.country,
    b.generic_id, g.name, df.name, g.therapeutic_role, g.indication,
    g.contraindication, g.classification, b.license_number,
    b.license_status, b.excipient, b.last_updated_on, g.last_updated_on
ORDER BY b.id
"""


def row_to_silver_record(row: dict[str, Any]) -> dict[str, Any]:
    """Convert one joined `abdm.*` row dict into a raw Silver record for `normalize_record()`."""
    brand_id = str(row["brand_id"])
    last_upd = row.get("last_updated_on")
    if last_upd is not None and not isinstance(last_upd, datetime):
        last_upd = datetime(last_upd.year, last_upd.month, last_upd.day, tzinfo=timezone.utc)

    record: dict[str, Any] = {
        "medicine_id": f"abdm_brand_{brand_id}",
        "medicineName": row.get("brand_name") or row.get("generic_name"),
        "brand_name": row.get("brand_name"),
        "generic_name": row.get("generic_name"),
        "medicine_type": "abdm",
        "dosage_form": row.get("dosage_form"),
        "route_of_administration": row.get("routes") or None,
        "salt_composition": row.get("salt_composition") or None,
        "therapeutic_class": row.get("therapeutic_role"),
        "drug_category": row.get("classification"),
        "description": row.get("indication"),
        "manufacturers": row.get("supplier_name"),
        "manufacturer_id": row.get("supplier_id"),
        "country_of_origin": row.get("supplier_country"),
        "source_name": "abdm",
        "source_product_id": brand_id,
        "lastupdate": last_upd.isoformat() if last_upd else None,
        # ABDM & SNOMED metadata (preserved via NormalizedMedicine extra="allow")
        "abdm_generic_id": row.get("generic_id"),
        "abdm_product_id": row.get("product_id"),
        "snomed_sctids": [str(s) for s in (row.get("snomed_sctids") or []) if s],
        "license_number": row.get("license_number"),
        "license_status": row.get("license_status"),
        "contraindication": row.get("contraindication"),
        "excipient": row.get("excipient"),
    }
    return {k: v for k, v in record.items() if v is not None and v != ""}


def iter_abdm_records(
    dsn: str | None = None,
    *,
    schema: str = "abdm",
    limit: int | None = None,
    batch_size: int = 2000,
) -> Iterator[dict[str, Any]]:
    """Stream normalized-ready records from PostgreSQL `abdm.*` tables."""
    resolved_dsn = dsn or os.getenv("DATABASE_URL")
    if not resolved_dsn:
        raise ValueError("Missing DATABASE_URL (pass dsn or set DATABASE_URL in .env)")
    if not schema.isidentifier():
        raise ValueError(f"Invalid schema name: {schema!r}")

    sql = _ABDM_QUERY.format(schema=schema) + (f" LIMIT {int(limit)}" if limit else "")
    with psycopg.connect(resolved_dsn) as conn:
        with conn.cursor(name="abdm_silver_stream", row_factory=psycopg.rows.dict_row) as cur:
            cur.itersize = batch_size
            cur.execute(sql)
            for row in cur:
                yield row_to_silver_record(row)