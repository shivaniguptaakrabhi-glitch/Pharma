"""Silver-stage dlt loader for ABDM/CDCI: `abdm.*` -> `silver_abdm.*` with quarantine & quality gate."""

from __future__ import annotations

import argparse
import json
import logging
import os
import tempfile
from typing import Any

import dlt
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
from silver.pg_ops import _SilverDb, configure_dlt_postgres_env
from silver.schema_hints import DEFAULT_MAX_ERROR_RATE, SilverQualityGateError

load_dotenv()
logger = logging.getLogger(__name__)


def _dedup_slug(slug: str, sctid: int, seen: set[str]) -> str:
    candidate = slug or f"item-{sctid}"
    if candidate in seen:
        candidate = f"{candidate}-{sctid}"
    seen.add(candidate)
    return candidate


def _make_abdm_resources(
    *,
    dose_forms: list[dict[str, Any]],
    routes: list[dict[str, Any]],
    brand_families: list[dict[str, Any]],
    suppliers: list[dict[str, Any]],
    substances: list[dict[str, Any]],
    clinical_drugs: list[dict[str, Any]],
    cd_ingredients: list[dict[str, Any]],
    cd_routes: list[dict[str, Any]],
    branded_drugs: list[dict[str, Any]],
    presentations: list[dict[str, Any]],
    quarantine: list[dict[str, Any]],
) -> list[Any]:
    @dlt.resource(
        name="abdm_dose_forms",
        write_disposition="merge",
        primary_key="sctid",
        columns={"sctid": {"data_type": "bigint"}, "name": {"data_type": "text"}, "raw_hash": {"data_type": "text"}, "row_hash": {"data_type": "text"}},
    )
    def r_dose_forms():
        yield from dose_forms

    @dlt.resource(
        name="abdm_routes",
        write_disposition="merge",
        primary_key="sctid",
        columns={"sctid": {"data_type": "bigint"}, "name": {"data_type": "text"}, "raw_hash": {"data_type": "text"}, "row_hash": {"data_type": "text"}},
    )
    def r_routes():
        yield from routes

    @dlt.resource(
        name="abdm_brand_families",
        write_disposition="merge",
        primary_key="abdm_product_sctid",
        columns={"abdm_product_sctid": {"data_type": "bigint"}, "family_name": {"data_type": "text"}, "raw_hash": {"data_type": "text"}, "row_hash": {"data_type": "text"}},
    )
    def r_brand_families():
        yield from brand_families

    @dlt.resource(
        name="abdm_suppliers",
        write_disposition="merge",
        primary_key="abdm_supplier_sctid",
        columns={
            "abdm_supplier_sctid": {"data_type": "bigint"},
            "party_name": {"data_type": "text"},
            "normalized_slug": {"data_type": "text"},
            "country": {"data_type": "text"},
            "raw_hash": {"data_type": "text"},
            "row_hash": {"data_type": "text"},
        },
    )
    def r_suppliers():
        yield from suppliers

    @dlt.resource(
        name="abdm_substances",
        write_disposition="merge",
        primary_key="snomed_sctid",
        columns={
            "snomed_sctid": {"data_type": "bigint"},
            "ingredient_name": {"data_type": "text"},
            "ingredient_slug": {"data_type": "text"},
            "cas_number": {"data_type": "text"},
            "unii": {"data_type": "text"},
            "description": {"data_type": "text"},
            "molecular_weight": {"data_type": "text"},
            "toxicity": {"data_type": "text"},
            "smiles": {"data_type": "text"},
            "inchi": {"data_type": "text"},
            "iupac_name": {"data_type": "text"},
            "molecular_formula": {"data_type": "text"},
            "last_updated_on": {"data_type": "date"},
            "raw_hash": {"data_type": "text"},
            "row_hash": {"data_type": "text"},
        },
    )
    def r_substances():
        yield from substances

    @dlt.resource(
        name="abdm_clinical_drugs",
        write_disposition="merge",
        primary_key="abdm_generic_sctid",
        columns={
            "abdm_generic_sctid": {"data_type": "bigint"},
            "canonical_name": {"data_type": "text"},
            "dose_form_sctid": {"data_type": "bigint"},
            "release_characteristic": {"data_type": "text"},
            "salt_composition_display": {"data_type": "text"},
            "ingredient_count": {"data_type": "bigint"},
            "therapeutic_role": {"data_type": "text"},
            "indication": {"data_type": "text"},
            "contraindication": {"data_type": "text"},
            "drug_interaction": {"data_type": "text"},
            "abdm_classification": {"data_type": "text"},
            "regulatory_source": {"data_type": "text"},
            "last_updated_on": {"data_type": "date"},
            "raw_hash": {"data_type": "text"},
            "row_hash": {"data_type": "text"},
        },
    )
    def r_clinical_drugs():
        yield from clinical_drugs

    @dlt.resource(
        name="abdm_clinical_drug_ingredients",
        write_disposition="replace",
        primary_key=["abdm_generic_sctid", "substance_sctid"],
        columns={
            "abdm_generic_sctid": {"data_type": "bigint"},
            "substance_sctid": {"data_type": "bigint"},
            "ingredient_order": {"data_type": "bigint"},
            "ingredient_name": {"data_type": "text"},
            "strength_raw": {"data_type": "text"},
            "strength_value": {"data_type": "decimal"},
            "strength_unit": {"data_type": "text"},
            "strength_mg": {"data_type": "decimal"},
            "denominator_value": {"data_type": "decimal"},
            "denominator_unit": {"data_type": "text"},
        },
    )
    def r_cd_ingredients():
        yield from cd_ingredients

    @dlt.resource(
        name="abdm_clinical_drug_routes",
        write_disposition="replace",
        primary_key=["abdm_generic_sctid", "route_sctid"],
        columns={"abdm_generic_sctid": {"data_type": "bigint"}, "route_sctid": {"data_type": "bigint"}},
    )
    def r_cd_routes():
        yield from cd_routes

    @dlt.resource(
        name="abdm_branded_drugs",
        write_disposition="merge",
        primary_key="abdm_brand_sctid",
        columns={
            "abdm_brand_sctid": {"data_type": "bigint"},
            "brand_drug_name": {"data_type": "text"},
            "abdm_product_sctid": {"data_type": "bigint"},
            "abdm_supplier_sctid": {"data_type": "bigint"},
            "abdm_generic_sctid": {"data_type": "bigint"},
            "license_number": {"data_type": "text"},
            "license_status": {"data_type": "text"},
            "excipient": {"data_type": "text"},
            "last_updated_on": {"data_type": "date"},
            "raw_hash": {"data_type": "text"},
            "row_hash": {"data_type": "text"},
        },
    )
    def r_branded_drugs():
        yield from branded_drugs

    @dlt.resource(
        name="abdm_presentations",
        write_disposition="merge",
        primary_key="abdm_brand_sctid",
        columns={
            "abdm_brand_sctid": {"data_type": "bigint"},
            "abdm_generic_sctid": {"data_type": "bigint"},
            "presentation_name": {"data_type": "text"},
            "pack_quantity": {"data_type": "decimal"},
            "pack_unit": {"data_type": "text"},
            "raw_hash": {"data_type": "text"},
            "row_hash": {"data_type": "text"},
        },
    )
    def r_presentations():
        yield from presentations

    resources: list[Any] = [
        r_dose_forms,
        r_routes,
        r_brand_families,
        r_suppliers,
        r_substances,
        r_clinical_drugs,
        r_cd_ingredients,
        r_cd_routes,
        r_branded_drugs,
        r_presentations,
    ]
    if quarantine:
        @dlt.resource(
            name="abdm_quarantine",
            write_disposition="append",
            columns={"raw_payload": {"data_type": "json"}},
        )
        def r_quarantine():
            yield from quarantine

        resources.append(r_quarantine)
    return resources


def run_abdm_silver(
    pg_dsn: str | None = None,
    *,
    abdm_schema: str = "abdm",
    silver_schema: str = "silver_abdm",
    max_error_rate: float | None = DEFAULT_MAX_ERROR_RATE,
) -> dict[str, Any]:
    """Read `abdm.*`, normalize & validate records, and load `silver_abdm.*` via dlt."""
    dsn = configure_dlt_postgres_env(pg_dsn)
    if not dsn:
        raise ValueError("Missing DATABASE_URL (pass pg_dsn or set DATABASE_URL in .env)")
    if not abdm_schema.isidentifier() or not silver_schema.isidentifier():
        raise ValueError("Invalid schema identifier")

    quarantine: list[dict[str, Any]] = []
    stats: dict[str, Any] = {
        "abdm_schema": abdm_schema,
        "silver_schema": silver_schema,
        "records_read": 0,
        "quarantined": 0,
        "error_rate": 0.0,
        "counts": {},
    }

    dose_forms: list[dict[str, Any]] = []
    routes: list[dict[str, Any]] = []
    brand_families: list[dict[str, Any]] = []
    suppliers: list[dict[str, Any]] = []
    substances: list[dict[str, Any]] = []
    clinical_drugs: list[dict[str, Any]] = []
    cd_ingredients: list[dict[str, Any]] = []
    cd_routes: list[dict[str, Any]] = []
    branded_drugs: list[dict[str, Any]] = []
    presentations: list[dict[str, Any]] = []

    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        with conn.cursor() as rcur:
            sub_names_by_id: dict[int, str] = {}
            seen_sup_slugs: set[str] = set()
            seen_sub_slugs: set[str] = set()

            for row in rcur.execute(sql.SQL("SELECT * FROM {a}.dose_form").format(a=sql.Identifier(abdm_schema))):
                stats["records_read"] += 1
                try:
                    dose_forms.append(normalize_lookup(row))
                except Exception as exc:
                    quarantine.append({"source_table": "dose_form", "external_record_id": str(row.get("id")), "error_message": str(exc), "raw_payload": dict(row)})

            for row in rcur.execute(sql.SQL("SELECT * FROM {a}.route_of_administration").format(a=sql.Identifier(abdm_schema))):
                stats["records_read"] += 1
                try:
                    routes.append(normalize_lookup(row))
                except Exception as exc:
                    quarantine.append({"source_table": "route_of_administration", "external_record_id": str(row.get("id")), "error_message": str(exc), "raw_payload": dict(row)})

            for row in rcur.execute(sql.SQL("SELECT * FROM {a}.product").format(a=sql.Identifier(abdm_schema))):
                stats["records_read"] += 1
                try:
                    n = normalize_lookup(row)
                    brand_families.append({"abdm_product_sctid": n["sctid"], "family_name": n["name"], "raw_hash": n["raw_hash"], "row_hash": n["row_hash"]})
                except Exception as exc:
                    quarantine.append({"source_table": "product", "external_record_id": str(row.get("id")), "error_message": str(exc), "raw_payload": dict(row)})

            for row in rcur.execute(sql.SQL("SELECT * FROM {a}.supplier").format(a=sql.Identifier(abdm_schema))):
                stats["records_read"] += 1
                try:
                    n = normalize_supplier(row)
                    n["normalized_slug"] = _dedup_slug(n["normalized_slug"], n["abdm_supplier_sctid"], seen_sup_slugs)
                    suppliers.append(n)
                except Exception as exc:
                    quarantine.append({"source_table": "supplier", "external_record_id": str(row.get("id")), "error_message": str(exc), "raw_payload": dict(row)})

            for row in rcur.execute(sql.SQL("SELECT * FROM {a}.substance").format(a=sql.Identifier(abdm_schema))):
                stats["records_read"] += 1
                try:
                    n = normalize_substance(row)
                    n["ingredient_slug"] = _dedup_slug(n["ingredient_slug"], n["snomed_sctid"], seen_sub_slugs)
                    sub_names_by_id[n["snomed_sctid"]] = n["ingredient_name"]
                    substances.append(n)
                except Exception as exc:
                    quarantine.append({"source_table": "substance", "external_record_id": str(row.get("id")), "error_message": str(exc), "raw_payload": dict(row)})

            gen_subs: dict[int, list[int]] = {}
            for row in rcur.execute(sql.SQL("SELECT generic_id, substance_id FROM {a}.generic_substance").format(a=sql.Identifier(abdm_schema))):
                gen_subs.setdefault(int(row["generic_id"]), []).append(int(row["substance_id"]))

            gen_routes: dict[int, list[int]] = {}
            for row in rcur.execute(sql.SQL("SELECT generic_id, route_id FROM {a}.generic_route").format(a=sql.Identifier(abdm_schema))):
                gen_routes.setdefault(int(row["generic_id"]), []).append(int(row["route_id"]))

            for row in rcur.execute(sql.SQL("SELECT * FROM {a}.generic").format(a=sql.Identifier(abdm_schema))):
                stats["records_read"] += 1
                try:
                    gid = int(row["id"])
                    sub_ids = gen_subs.get(gid, [])
                    sub_names = [sub_names_by_id.get(sid, f"substance_{sid}") for sid in sub_ids]
                    drug, ings, r_ids = normalize_clinical_drug(
                        row, substance_names=sub_names, substance_ids=sub_ids, route_ids=gen_routes.get(gid, [])
                    )
                    clinical_drugs.append(drug)
                    cd_ingredients.extend(ings)
                    for rid in r_ids:
                        cd_routes.append({"abdm_generic_sctid": drug["abdm_generic_sctid"], "route_sctid": rid})
                except Exception as exc:
                    quarantine.append({"source_table": "generic", "external_record_id": str(row.get("id")), "error_message": str(exc), "raw_payload": dict(row)})

            for row in rcur.execute(sql.SQL("SELECT * FROM {a}.brand").format(a=sql.Identifier(abdm_schema))):
                stats["records_read"] += 1
                try:
                    b = normalize_brand(row)
                    branded_drugs.append({
                        "abdm_brand_sctid": b["abdm_brand_sctid"],
                        "brand_drug_name": b["brand_drug_name"],
                        "abdm_product_sctid": b["abdm_product_sctid"],
                        "abdm_supplier_sctid": b["abdm_supplier_sctid"],
                        "abdm_generic_sctid": b["abdm_generic_sctid"],
                        "license_number": b["license_number"],
                        "license_status": b["license_status"],
                        "excipient": b["excipient"],
                        "last_updated_on": b["last_updated_on"],
                        "raw_hash": b["raw_hash"],
                        "row_hash": b["row_hash"],
                    })
                    presentations.append({
                        "abdm_brand_sctid": b["abdm_brand_sctid"],
                        "abdm_generic_sctid": b["abdm_generic_sctid"],
                        "presentation_name": b["brand_drug_name"],
                        "pack_quantity": b["pack_quantity"],
                        "pack_unit": b["pack_unit"],
                        "raw_hash": b["raw_hash"],
                        "row_hash": sha256_json((b["abdm_brand_sctid"], b["brand_drug_name"], b["pack_quantity"], b["pack_unit"])),
                    })
                except Exception as exc:
                    quarantine.append({"source_table": "brand", "external_record_id": str(row.get("id")), "error_message": str(exc), "raw_payload": dict(row)})

    stats["quarantined"] = len(quarantine)
    stats["error_rate"] = round(len(quarantine) / max(stats["records_read"], 1), 6)
    stats["counts"] = {
        "dose_forms": len(dose_forms),
        "routes": len(routes),
        "brand_families": len(brand_families),
        "suppliers": len(suppliers),
        "substances": len(substances),
        "clinical_drugs": len(clinical_drugs),
        "clinical_drug_ingredients": len(cd_ingredients),
        "clinical_drug_routes": len(cd_routes),
        "branded_drugs": len(branded_drugs),
        "presentations": len(presentations),
    }

    with _SilverDb(dsn, silver_schema) as lock_db:
        lock_db.acquire_writer_lock()
        pipelines_dir = os.path.join(tempfile.gettempdir(), f"pharma_abdm_dlt_{silver_schema}")
        pipeline = dlt.pipeline(
            pipeline_name=f"pharma_abdm_silver_{silver_schema}",
            destination="postgres",
            dataset_name=silver_schema,
            pipelines_dir=pipelines_dir,
        )

        # Quality gate BEFORE committing business tables via dlt
        if stats["records_read"] == 0 or (max_error_rate is not None and stats["error_rate"] > max_error_rate):
            if quarantine:
                @dlt.resource(name="abdm_quarantine", write_disposition="append", columns={"raw_payload": {"data_type": "json"}})
                def _q_only():
                    yield from quarantine

                pipeline.run([_q_only])
            raise SilverQualityGateError(
                f"ABDM Silver quality gate failed: read={stats['records_read']} quarantined={stats['quarantined']} error_rate={stats['error_rate']}",
                stats=stats,
            )

        resources = _make_abdm_resources(
            dose_forms=dose_forms,
            routes=routes,
            brand_families=brand_families,
            suppliers=suppliers,
            substances=substances,
            clinical_drugs=clinical_drugs,
            cd_ingredients=cd_ingredients,
            cd_routes=cd_routes,
            branded_drugs=branded_drugs,
            presentations=presentations,
            quarantine=quarantine,
        )
        load_info = pipeline.run(resources)
        load_info.raise_on_failed_jobs()

    logger.info("ABDM Silver dlt load complete: %s", stats)
    return stats


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Normalize `abdm.*` into `silver_abdm.*` via dlt.")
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
