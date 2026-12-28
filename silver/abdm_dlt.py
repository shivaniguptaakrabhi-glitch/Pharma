"""Silver-stage loader for ABDM/CDCI: `abdm.*` -> `silver_abdm.*` with quarantine & quality gate."""

from __future__ import annotations

import argparse
import json
import logging
import os
from typing import Any

import psycopg
from dotenv import load_dotenv
from psycopg import sql
from psycopg.rows import dict_row

from silver.abdm_normalize import (
    normalize_brand,
    normalize_clinical_drug,
    normalize_lookup,
    normalize_substance,
    normalize_supplier,
    sha256_json,
)
from silver.schema_hints import DEFAULT_MAX_ERROR_RATE, SilverLockError, SilverQualityGateError

load_dotenv()
logger = logging.getLogger(__name__)

_DDL = """
CREATE SCHEMA IF NOT EXISTS {s};

CREATE TABLE IF NOT EXISTS {s}.abdm_dose_forms (
    sctid BIGINT PRIMARY KEY,
    name TEXT NOT NULL,
    raw_hash TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS {s}.abdm_routes (
    sctid BIGINT PRIMARY KEY,
    name TEXT NOT NULL,
    raw_hash TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS {s}.abdm_brand_families (
    abdm_product_sctid BIGINT PRIMARY KEY,
    family_name TEXT NOT NULL,
    raw_hash TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS {s}.abdm_suppliers (
    abdm_supplier_sctid BIGINT PRIMARY KEY,
    party_name TEXT NOT NULL,
    normalized_slug TEXT NOT NULL UNIQUE,
    country TEXT,
    raw_hash TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS {s}.abdm_substances (
    snomed_sctid BIGINT PRIMARY KEY,
    ingredient_name TEXT NOT NULL,
    ingredient_slug TEXT NOT NULL UNIQUE,
    cas_number TEXT,
    unii TEXT,
    description TEXT,
    molecular_weight TEXT,
    toxicity TEXT,
    smiles TEXT,
    inchi TEXT,
    iupac_name TEXT,
    molecular_formula TEXT,
    last_updated_on DATE,
    raw_hash TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS {s}.abdm_clinical_drugs (
    abdm_generic_sctid BIGINT PRIMARY KEY,
    canonical_name TEXT NOT NULL,
    dose_form_sctid BIGINT,
    release_characteristic TEXT,
    salt_composition_display TEXT,
    ingredient_count SMALLINT NOT NULL DEFAULT 0,
    therapeutic_role TEXT,
    indication TEXT,
    contraindication TEXT,
    drug_interaction TEXT,
    abdm_classification TEXT,
    regulatory_source TEXT,
    last_updated_on DATE,
    raw_hash TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS {s}.abdm_clinical_drug_ingredients (
    abdm_generic_sctid BIGINT NOT NULL,
    substance_sctid BIGINT NOT NULL,
    ingredient_order SMALLINT NOT NULL CHECK (ingredient_order > 0),
    ingredient_name TEXT NOT NULL,
    strength_raw TEXT,
    strength_value NUMERIC(12, 4),
    strength_unit TEXT,
    strength_mg NUMERIC(18, 6),
    denominator_value NUMERIC(12, 4),
    denominator_unit TEXT,
    PRIMARY KEY (abdm_generic_sctid, substance_sctid),
    UNIQUE (abdm_generic_sctid, ingredient_order)
);

CREATE TABLE IF NOT EXISTS {s}.abdm_clinical_drug_routes (
    abdm_generic_sctid BIGINT NOT NULL,
    route_sctid BIGINT NOT NULL,
    PRIMARY KEY (abdm_generic_sctid, route_sctid)
);

CREATE TABLE IF NOT EXISTS {s}.abdm_branded_drugs (
    abdm_brand_sctid BIGINT PRIMARY KEY,
    brand_drug_name TEXT NOT NULL,
    abdm_product_sctid BIGINT,
    abdm_supplier_sctid BIGINT,
    abdm_generic_sctid BIGINT,
    license_number TEXT,
    license_status TEXT,
    excipient TEXT,
    last_updated_on DATE,
    raw_hash TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS {s}.abdm_presentations (
    abdm_brand_sctid BIGINT PRIMARY KEY,
    abdm_generic_sctid BIGINT,
    presentation_name TEXT NOT NULL,
    pack_quantity NUMERIC(12, 4),
    pack_unit TEXT,
    raw_hash TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (pack_quantity IS NULL OR pack_unit IS NOT NULL)
);

CREATE TABLE IF NOT EXISTS {s}.abdm_quarantine (
    quarantine_id BIGSERIAL PRIMARY KEY,
    source_table TEXT NOT NULL,
    external_record_id TEXT,
    error_message TEXT NOT NULL,
    raw_payload JSONB NOT NULL,
    failed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
"""


def _dedup_slug(slug: str, sctid: int, seen: set[str]) -> str:
    candidate = slug or f"item-{sctid}"
    if candidate in seen:
        candidate = f"{candidate}-{sctid}"
    seen.add(candidate)
    return candidate


def _upsert_batch(cur: psycopg.Cursor, query: sql.Composed, rows: list[tuple[Any, ...]]) -> int:
    if not rows:
        return 0
    cur.executemany(query, rows)
    return len(rows)


def run_abdm_silver(
    pg_dsn: str | None = None,
    *,
    abdm_schema: str = "abdm",
    silver_schema: str = "silver_abdm",
    max_error_rate: float | None = DEFAULT_MAX_ERROR_RATE,
) -> dict[str, Any]:
    """Read `abdm.*`, normalize & validate records, and idempotently load `silver_abdm.*`."""
    dsn = pg_dsn or os.getenv("DATABASE_URL")
    if not dsn:
        raise ValueError("Missing DATABASE_URL (pass pg_dsn or set DATABASE_URL in .env)")
    if not abdm_schema.isidentifier() or not silver_schema.isidentifier():
        raise ValueError("Invalid schema identifier")

    quarantine: list[tuple[str, str | None, str, str]] = []
    stats: dict[str, Any] = {
        "abdm_schema": abdm_schema,
        "silver_schema": silver_schema,
        "records_read": 0,
        "quarantined": 0,
        "error_rate": 0.0,
        "counts": {},
    }

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_xact_lock(hashtext(%s))", (f"silver_abdm_{silver_schema}",))
            if not cur.fetchone()[0]:
                raise SilverLockError("Another ABDM Silver loader is already running.")

            cur.execute(sql.SQL(_DDL).format(s=sql.Identifier(silver_schema)))

        with conn.cursor(row_factory=dict_row) as rcur:
            # 1. Lookups & Substances
            dose_forms, routes, products, suppliers, substances = [], [], [], [], []
            sub_names_by_id: dict[int, str] = {}
            seen_sup_slugs: set[str] = set()
            seen_sub_slugs: set[str] = set()

            for row in rcur.execute(sql.SQL("SELECT * FROM {a}.dose_form").format(a=sql.Identifier(abdm_schema))):
                stats["records_read"] += 1
                try:
                    n = normalize_lookup(row)
                    dose_forms.append((n["sctid"], n["name"], n["raw_hash"], n["row_hash"]))
                except Exception as exc:
                    quarantine.append(("dose_form", str(row.get("id")), str(exc), json.dumps(row, default=str)))

            for row in rcur.execute(sql.SQL("SELECT * FROM {a}.route_of_administration").format(a=sql.Identifier(abdm_schema))):
                stats["records_read"] += 1
                try:
                    n = normalize_lookup(row)
                    routes.append((n["sctid"], n["name"], n["raw_hash"], n["row_hash"]))
                except Exception as exc:
                    quarantine.append(("route_of_administration", str(row.get("id")), str(exc), json.dumps(row, default=str)))

            for row in rcur.execute(sql.SQL("SELECT * FROM {a}.product").format(a=sql.Identifier(abdm_schema))):
                stats["records_read"] += 1
                try:
                    n = normalize_lookup(row)
                    products.append((n["sctid"], n["name"], n["raw_hash"], n["row_hash"]))
                except Exception as exc:
                    quarantine.append(("product", str(row.get("id")), str(exc), json.dumps(row, default=str)))

            for row in rcur.execute(sql.SQL("SELECT * FROM {a}.supplier").format(a=sql.Identifier(abdm_schema))):
                stats["records_read"] += 1
                try:
                    n = normalize_supplier(row)
                    slug = _dedup_slug(n["normalized_slug"], n["abdm_supplier_sctid"], seen_sup_slugs)
                    suppliers.append((n["abdm_supplier_sctid"], n["party_name"], slug, n["country"], n["raw_hash"], n["row_hash"]))
                except Exception as exc:
                    quarantine.append(("supplier", str(row.get("id")), str(exc), json.dumps(row, default=str)))

            for row in rcur.execute(sql.SQL("SELECT * FROM {a}.substance").format(a=sql.Identifier(abdm_schema))):
                stats["records_read"] += 1
                try:
                    n = normalize_substance(row)
                    slug = _dedup_slug(n["ingredient_slug"], n["snomed_sctid"], seen_sub_slugs)
                    sub_names_by_id[n["snomed_sctid"]] = n["ingredient_name"]
                    substances.append((
                        n["snomed_sctid"], n["ingredient_name"], slug, n["cas_number"], n["unii"],
                        n["description"], n["molecular_weight"], n["toxicity"], n["smiles"], n["inchi"],
                        n["iupac_name"], n["molecular_formula"], n["last_updated_on"], n["raw_hash"], n["row_hash"],
                    ))
                except Exception as exc:
                    quarantine.append(("substance", str(row.get("id")), str(exc), json.dumps(row, default=str)))

            # 2. Generic -> Substance & Route maps
            gen_subs: dict[int, list[int]] = {}
            for row in rcur.execute(sql.SQL("SELECT generic_id, substance_id FROM {a}.generic_substance").format(a=sql.Identifier(abdm_schema))):
                gen_subs.setdefault(int(row["generic_id"]), []).append(int(row["substance_id"]))

            gen_routes: dict[int, list[int]] = {}
            for row in rcur.execute(sql.SQL("SELECT generic_id, route_id FROM {a}.generic_route").format(a=sql.Identifier(abdm_schema))):
                gen_routes.setdefault(int(row["generic_id"]), []).append(int(row["route_id"]))

            clinical_drugs, cd_ingredients, cd_routes = [], [], []
            for row in rcur.execute(sql.SQL("SELECT * FROM {a}.generic").format(a=sql.Identifier(abdm_schema))):
                stats["records_read"] += 1
                try:
                    gid = int(row["id"])
                    sub_ids = gen_subs.get(gid, [])
                    sub_names = [sub_names_by_id.get(sid, f"substance_{sid}") for sid in sub_ids]
                    drug, ings, r_ids = normalize_clinical_drug(
                        row, substance_names=sub_names, substance_ids=sub_ids, route_ids=gen_routes.get(gid, [])
                    )
                    clinical_drugs.append((
                        drug["abdm_generic_sctid"], drug["canonical_name"], drug["dose_form_sctid"],
                        drug["release_characteristic"], drug["salt_composition_display"], drug["ingredient_count"],
                        drug["therapeutic_role"], drug["indication"], drug["contraindication"], drug["drug_interaction"],
                        drug["abdm_classification"], drug["regulatory_source"], drug["last_updated_on"],
                        drug["raw_hash"], drug["row_hash"],
                    ))
                    for ing in ings:
                        cd_ingredients.append((
                            ing["abdm_generic_sctid"], ing["substance_sctid"], ing["ingredient_order"],
                            ing["ingredient_name"], ing["strength_raw"], ing["strength_value"],
                            ing["strength_unit"], ing["strength_mg"], ing["denominator_value"], ing["denominator_unit"],
                        ))
                    for rid in r_ids:
                        cd_routes.append((drug["abdm_generic_sctid"], rid))
                except Exception as exc:
                    quarantine.append(("generic", str(row.get("id")), str(exc), json.dumps(row, default=str)))

            # 3. Branded Drugs & Presentations
            branded_drugs, presentations = [], []
            for row in rcur.execute(sql.SQL("SELECT * FROM {a}.brand").format(a=sql.Identifier(abdm_schema))):
                stats["records_read"] += 1
                try:
                    b = normalize_brand(row)
                    branded_drugs.append((
                        b["abdm_brand_sctid"], b["brand_drug_name"], b["abdm_product_sctid"],
                        b["abdm_supplier_sctid"], b["abdm_generic_sctid"], b["license_number"],
                        b["license_status"], b["excipient"], b["last_updated_on"], b["raw_hash"], b["row_hash"],
                    ))
                    pres_row_hash = sha256_json((b["abdm_brand_sctid"], b["brand_drug_name"], b["pack_quantity"], b["pack_unit"]))
                    presentations.append((
                        b["abdm_brand_sctid"], b["abdm_generic_sctid"], b["brand_drug_name"],
                        b["pack_quantity"], b["pack_unit"], b["raw_hash"], pres_row_hash,
                    ))
                except Exception as exc:
                    quarantine.append(("brand", str(row.get("id")), str(exc), json.dumps(row, default=str)))

        # Quality gate BEFORE committing business tables
        stats["quarantined"] = len(quarantine)
        stats["error_rate"] = round(len(quarantine) / max(stats["records_read"], 1), 6)
        if stats["records_read"] == 0 or (max_error_rate is not None and stats["error_rate"] > max_error_rate):
            conn.rollback()
            if quarantine:
                with conn.cursor() as qcur:
                    qcur.execute(sql.SQL(_DDL).format(s=sql.Identifier(silver_schema)))
                    qcur.executemany(
                        sql.SQL("INSERT INTO {s}.abdm_quarantine (source_table, external_record_id, error_message, raw_payload) VALUES (%s, %s, %s, %s::jsonb)").format(s=sql.Identifier(silver_schema)),
                        quarantine,
                    )
                conn.commit()
            raise SilverQualityGateError(
                f"ABDM Silver quality gate failed: read={stats['records_read']} quarantined={stats['quarantined']} error_rate={stats['error_rate']}",
                stats=stats,
            )

        s_id = sql.Identifier(silver_schema)
        with conn.cursor() as wcur:
            stats["counts"]["dose_forms"] = _upsert_batch(wcur, sql.SQL("INSERT INTO {s}.abdm_dose_forms (sctid, name, raw_hash, row_hash) VALUES (%s,%s,%s,%s) ON CONFLICT (sctid) DO UPDATE SET name=EXCLUDED.name, raw_hash=EXCLUDED.raw_hash, row_hash=EXCLUDED.row_hash, updated_at=NOW() WHERE {s}.abdm_dose_forms.row_hash IS DISTINCT FROM EXCLUDED.row_hash").format(s=s_id), dose_forms)
            stats["counts"]["routes"] = _upsert_batch(wcur, sql.SQL("INSERT INTO {s}.abdm_routes (sctid, name, raw_hash, row_hash) VALUES (%s,%s,%s,%s) ON CONFLICT (sctid) DO UPDATE SET name=EXCLUDED.name, raw_hash=EXCLUDED.raw_hash, row_hash=EXCLUDED.row_hash, updated_at=NOW() WHERE {s}.abdm_routes.row_hash IS DISTINCT FROM EXCLUDED.row_hash").format(s=s_id), routes)
            stats["counts"]["brand_families"] = _upsert_batch(wcur, sql.SQL("INSERT INTO {s}.abdm_brand_families (abdm_product_sctid, family_name, raw_hash, row_hash) VALUES (%s,%s,%s,%s) ON CONFLICT (abdm_product_sctid) DO UPDATE SET family_name=EXCLUDED.family_name, raw_hash=EXCLUDED.raw_hash, row_hash=EXCLUDED.row_hash, updated_at=NOW() WHERE {s}.abdm_brand_families.row_hash IS DISTINCT FROM EXCLUDED.row_hash").format(s=s_id), products)
            stats["counts"]["suppliers"] = _upsert_batch(wcur, sql.SQL("INSERT INTO {s}.abdm_suppliers (abdm_supplier_sctid, party_name, normalized_slug, country, raw_hash, row_hash) VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (abdm_supplier_sctid) DO UPDATE SET party_name=EXCLUDED.party_name, normalized_slug=EXCLUDED.normalized_slug, country=EXCLUDED.country, raw_hash=EXCLUDED.raw_hash, row_hash=EXCLUDED.row_hash, updated_at=NOW() WHERE {s}.abdm_suppliers.row_hash IS DISTINCT FROM EXCLUDED.row_hash").format(s=s_id), suppliers)
            stats["counts"]["substances"] = _upsert_batch(wcur, sql.SQL("INSERT INTO {s}.abdm_substances (snomed_sctid, ingredient_name, ingredient_slug, cas_number, unii, description, molecular_weight, toxicity, smiles, inchi, iupac_name, molecular_formula, last_updated_on, raw_hash, row_hash) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (snomed_sctid) DO UPDATE SET ingredient_name=EXCLUDED.ingredient_name, ingredient_slug=EXCLUDED.ingredient_slug, cas_number=EXCLUDED.cas_number, unii=EXCLUDED.unii, description=EXCLUDED.description, molecular_weight=EXCLUDED.molecular_weight, toxicity=EXCLUDED.toxicity, smiles=EXCLUDED.smiles, inchi=EXCLUDED.inchi, iupac_name=EXCLUDED.iupac_name, molecular_formula=EXCLUDED.molecular_formula, last_updated_on=EXCLUDED.last_updated_on, raw_hash=EXCLUDED.raw_hash, row_hash=EXCLUDED.row_hash, updated_at=NOW() WHERE {s}.abdm_substances.row_hash IS DISTINCT FROM EXCLUDED.row_hash").format(s=s_id), substances)
            stats["counts"]["clinical_drugs"] = _upsert_batch(wcur, sql.SQL("INSERT INTO {s}.abdm_clinical_drugs (abdm_generic_sctid, canonical_name, dose_form_sctid, release_characteristic, salt_composition_display, ingredient_count, therapeutic_role, indication, contraindication, drug_interaction, abdm_classification, regulatory_source, last_updated_on, raw_hash, row_hash) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (abdm_generic_sctid) DO UPDATE SET canonical_name=EXCLUDED.canonical_name, dose_form_sctid=EXCLUDED.dose_form_sctid, release_characteristic=EXCLUDED.release_characteristic, salt_composition_display=EXCLUDED.salt_composition_display, ingredient_count=EXCLUDED.ingredient_count, therapeutic_role=EXCLUDED.therapeutic_role, indication=EXCLUDED.indication, contraindication=EXCLUDED.contraindication, drug_interaction=EXCLUDED.drug_interaction, abdm_classification=EXCLUDED.abdm_classification, regulatory_source=EXCLUDED.regulatory_source, last_updated_on=EXCLUDED.last_updated_on, raw_hash=EXCLUDED.raw_hash, row_hash=EXCLUDED.row_hash, updated_at=NOW() WHERE {s}.abdm_clinical_drugs.row_hash IS DISTINCT FROM EXCLUDED.row_hash").format(s=s_id), clinical_drugs)

            wcur.execute(sql.SQL("TRUNCATE {s}.abdm_clinical_drug_ingredients, {s}.abdm_clinical_drug_routes").format(s=s_id))
            stats["counts"]["clinical_drug_ingredients"] = _upsert_batch(wcur, sql.SQL("INSERT INTO {s}.abdm_clinical_drug_ingredients (abdm_generic_sctid, substance_sctid, ingredient_order, ingredient_name, strength_raw, strength_value, strength_unit, strength_mg, denominator_value, denominator_unit) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)").format(s=s_id), cd_ingredients)
            stats["counts"]["clinical_drug_routes"] = _upsert_batch(wcur, sql.SQL("INSERT INTO {s}.abdm_clinical_drug_routes (abdm_generic_sctid, route_sctid) VALUES (%s,%s)").format(s=s_id), cd_routes)

            stats["counts"]["branded_drugs"] = _upsert_batch(wcur, sql.SQL("INSERT INTO {s}.abdm_branded_drugs (abdm_brand_sctid, brand_drug_name, abdm_product_sctid, abdm_supplier_sctid, abdm_generic_sctid, license_number, license_status, excipient, last_updated_on, raw_hash, row_hash) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (abdm_brand_sctid) DO UPDATE SET brand_drug_name=EXCLUDED.brand_drug_name, abdm_product_sctid=EXCLUDED.abdm_product_sctid, abdm_supplier_sctid=EXCLUDED.abdm_supplier_sctid, abdm_generic_sctid=EXCLUDED.abdm_generic_sctid, license_number=EXCLUDED.license_number, license_status=EXCLUDED.license_status, excipient=EXCLUDED.excipient, last_updated_on=EXCLUDED.last_updated_on, raw_hash=EXCLUDED.raw_hash, row_hash=EXCLUDED.row_hash, updated_at=NOW() WHERE {s}.abdm_branded_drugs.row_hash IS DISTINCT FROM EXCLUDED.row_hash").format(s=s_id), branded_drugs)
            stats["counts"]["presentations"] = _upsert_batch(wcur, sql.SQL("INSERT INTO {s}.abdm_presentations (abdm_brand_sctid, abdm_generic_sctid, presentation_name, pack_quantity, pack_unit, raw_hash, row_hash) VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (abdm_brand_sctid) DO UPDATE SET abdm_generic_sctid=EXCLUDED.abdm_generic_sctid, presentation_name=EXCLUDED.presentation_name, pack_quantity=EXCLUDED.pack_quantity, pack_unit=EXCLUDED.pack_unit, raw_hash=EXCLUDED.raw_hash, row_hash=EXCLUDED.row_hash, updated_at=NOW() WHERE {s}.abdm_presentations.row_hash IS DISTINCT FROM EXCLUDED.row_hash").format(s=s_id), presentations)

            if quarantine:
                wcur.executemany(
                    sql.SQL("INSERT INTO {s}.abdm_quarantine (source_table, external_record_id, error_message, raw_payload) VALUES (%s,%s,%s,%s::jsonb)").format(s=s_id),
                    quarantine,
                )
        conn.commit()

    logger.info("ABDM Silver load complete: %s", stats)
    return stats


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Normalize `abdm.*` into `silver_abdm.*`.")
    ap.add_argument("--pg-dsn", default=None)
    ap.add_argument("--abdm-schema", default="abdm")
    ap.add_argument("--silver-schema", default="silver_abdm")
    ap.add_argument("--max-error-rate", type=float, default=DEFAULT_MAX_ERROR_RATE)
    args = ap.parse_args()
    run_abdm_silver(
        pg_dsn=args.pg_dsn,
        abdm_schema=args.abdm_schema,
        silver_schema=args.silver_schema,
        max_error_rate=args.max_error_rate,
    )


if __name__ == "__main__":
    main()