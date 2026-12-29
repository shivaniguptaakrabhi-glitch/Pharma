"""Silver-stage dlt loader for ABDM/CDCI: R2 (`abdm/raw/`) / TSV -> `silver_abdm.*` with batching, quarantine & quality gate."""

from __future__ import annotations

import argparse
from collections import deque
from datetime import date
import logging
import os
import tempfile
from pathlib import Path
from typing import Any, Iterator

import dlt
from dotenv import load_dotenv

from bronze.abdm.abdm_r2upload import (
    DEFAULT_ABDM_DIR,
    _iter_tsv_rows,
    _none_if_empty,
    _parse_date,
    download_abdm_raw_from_r2,
)
from silver.normalization.abdm_normalize import (
    normalize_brand,
    normalize_clinical_drug,
    normalize_lookup,
    normalize_substance,
    normalize_supplier,
    sha256_json,
)
from silver.dlt.pg_ops import _SilverDb, configure_dlt_postgres_env
from silver.dlt.recovery import _abort_pending_packages
from silver.dlt.schema_hints import DEFAULT_MAX_ERROR_RATE, SilverQualityGateError

load_dotenv()
logger = logging.getLogger(__name__)


def _dedup_slug(slug: str, sctid: int, seen: set[str]) -> str:
    candidate = slug or f"item-{sctid}"
    if candidate in seen:
        candidate = f"{candidate}-{sctid}"
    seen.add(candidate)
    return candidate


def _emit(items: Any) -> Iterator[Any]:
    src = items() if callable(items) else items
    yield from src


def _unwrap_quality_gate(exc: BaseException) -> SilverQualityGateError | None:
    queue: deque[BaseException] = deque([exc])
    seen: set[int] = set()
    while queue:
        cur = queue.popleft()
        if id(cur) in seen:
            continue
        seen.add(id(cur))
        if isinstance(cur, SilverQualityGateError):
            return cur
        for attr in ("exception", "__cause__", "__context__"):
            nxt = getattr(cur, attr, None)
            if isinstance(nxt, BaseException) and id(nxt) not in seen:
                queue.append(nxt)
    return None


def _make_abdm_resources(
    *,
    dose_forms: Any,
    routes: Any,
    brand_families: Any,
    suppliers: Any,
    substances: Any,
    clinical_drugs: Any,
    cd_ingredients: Any,
    cd_routes: Any,
    branded_drugs: Any,
    presentations: Any,
    quarantine: Any,
    include_quarantine: bool = False,
) -> list[Any]:
    @dlt.resource(
        name="abdm_dose_forms",
        write_disposition="merge",
        primary_key="sctid",
        columns={"sctid": {"data_type": "bigint"}, "name": {"data_type": "text"}, "raw_hash": {"data_type": "text"}, "row_hash": {"data_type": "text"}},
    )
    def r_dose_forms():
        yield from _emit(dose_forms)

    @dlt.resource(
        name="abdm_routes",
        write_disposition="merge",
        primary_key="sctid",
        columns={"sctid": {"data_type": "bigint"}, "name": {"data_type": "text"}, "raw_hash": {"data_type": "text"}, "row_hash": {"data_type": "text"}},
    )
    def r_routes():
        yield from _emit(routes)

    @dlt.resource(
        name="abdm_brand_families",
        write_disposition="merge",
        primary_key="abdm_product_sctid",
        columns={"abdm_product_sctid": {"data_type": "bigint"}, "family_name": {"data_type": "text"}, "raw_hash": {"data_type": "text"}, "row_hash": {"data_type": "text"}},
    )
    def r_brand_families():
        yield from _emit(brand_families)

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
        yield from _emit(suppliers)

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
        yield from _emit(substances)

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
        yield from _emit(clinical_drugs)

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
        yield from _emit(cd_ingredients)

    @dlt.resource(
        name="abdm_clinical_drug_routes",
        write_disposition="replace",
        primary_key=["abdm_generic_sctid", "route_sctid"],
        columns={"abdm_generic_sctid": {"data_type": "bigint"}, "route_sctid": {"data_type": "bigint"}},
    )
    def r_cd_routes():
        yield from _emit(cd_routes)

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
        yield from _emit(branded_drugs)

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
        yield from _emit(presentations)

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
    if include_quarantine or (not callable(quarantine) and quarantine):
        @dlt.resource(
            name="abdm_quarantine",
            write_disposition="append",
            columns={"raw_payload": {"data_type": "json"}},
        )
        def r_quarantine():
            yield from _emit(quarantine)

        resources.append(r_quarantine)
    return resources


def _parse_iso_date(raw_val: str) -> date | None:
    iso = _parse_date(raw_val)
    return date.fromisoformat(iso) if iso else None


def run_abdm_silver(
    pg_dsn: str | None = None,
    *,
    data_dir: str | Path = DEFAULT_ABDM_DIR,
    use_r2_source: bool = False,
    bucket: str | None = None,
    s3_client: Any = None,
    silver_schema: str = "silver_abdm",
    max_error_rate: float | None = DEFAULT_MAX_ERROR_RATE,
    batch_size: int = 5000,
    loader_file_format: str | None = "csv",
    source_label: str | None = None,
) -> dict[str, Any]:
    """Stream ABDM *Master.txt files (directly from R2 or local dir), normalize in batches, and load `silver_abdm.*` via dlt."""
    dsn = configure_dlt_postgres_env(pg_dsn)
    if not dsn:
        raise ValueError("Missing DATABASE_URL (pass pg_dsn or set DATABASE_URL in .env)")
    if not silver_schema.isidentifier():
        raise ValueError("Invalid schema identifier")
    if batch_size < 1:
        raise ValueError("batch_size must be >= 1")

    if use_r2_source:
        with tempfile.TemporaryDirectory(prefix="abdm_silver_r2_") as tmp_dir:
            downloaded_dir = download_abdm_raw_from_r2(tmp_dir, bucket=bucket, s3_client=s3_client)
            resolved_label = f"s3://{bucket}/abdm/raw/" if bucket else str(downloaded_dir)
            return run_abdm_silver(
                pg_dsn=dsn,
                data_dir=downloaded_dir,
                use_r2_source=False,
                silver_schema=silver_schema,
                max_error_rate=max_error_rate,
                batch_size=batch_size,
                loader_file_format=loader_file_format,
                source_label=resolved_label,
            )

    folder = Path(data_dir)
    if not folder.is_dir():
        raise FileNotFoundError(f"ABDM directory not found: {folder}")

    quarantine: list[dict[str, Any]] = []
    counts: dict[str, int] = {
        "dose_forms": 0,
        "routes": 0,
        "brand_families": 0,
        "suppliers": 0,
        "substances": 0,
        "clinical_drugs": 0,
        "clinical_drug_ingredients": 0,
        "clinical_drug_routes": 0,
        "branded_drugs": 0,
        "presentations": 0,
    }
    stats: dict[str, Any] = {
        "source": source_label or str(folder),
        "silver_schema": silver_schema,
        "records_read": 0,
        "quarantined": 0,
        "error_rate": 0.0,
        "counts": counts,
    }

    dose_forms: list[dict[str, Any]] = []
    routes: list[dict[str, Any]] = []
    brand_families: list[dict[str, Any]] = []
    suppliers: list[dict[str, Any]] = []
    substances: list[dict[str, Any]] = []

    sub_names_by_id: dict[int, str] = {}
    seen_sup_slugs: set[str] = set()
    seen_sub_slugs: set[str] = set()

    for r in _iter_tsv_rows(folder, "DrugFormMaster", 2):
        row = {"id": r[0], "name": r[1]}
        stats["records_read"] += 1
        try:
            dose_forms.append(normalize_lookup(row))
        except Exception as exc:
            quarantine.append({"source_table": "dose_form", "external_record_id": str(row.get("id")), "error_message": str(exc), "raw_payload": row})
    counts["dose_forms"] = len(dose_forms)

    for r in _iter_tsv_rows(folder, "RouteOfAdministrationMaster", 2):
        row = {"id": r[0], "name": r[1]}
        stats["records_read"] += 1
        try:
            routes.append(normalize_lookup(row))
        except Exception as exc:
            quarantine.append({"source_table": "route_of_administration", "external_record_id": str(row.get("id")), "error_message": str(exc), "raw_payload": row})
    counts["routes"] = len(routes)

    for r in _iter_tsv_rows(folder, "ProductMaster", 2):
        row = {"id": r[0], "name": r[1]}
        stats["records_read"] += 1
        try:
            n = normalize_lookup(row)
            brand_families.append({"abdm_product_sctid": n["sctid"], "family_name": n["name"], "raw_hash": n["raw_hash"], "row_hash": n["row_hash"]})
        except Exception as exc:
            quarantine.append({"source_table": "product", "external_record_id": str(row.get("id")), "error_message": str(exc), "raw_payload": row})
    counts["brand_families"] = len(brand_families)

    for r in _iter_tsv_rows(folder, "SupplierMaster", 3):
        row = {"id": r[0], "name": r[1], "country": _none_if_empty(r[2])}
        stats["records_read"] += 1
        try:
            n = normalize_supplier(row)
            n["normalized_slug"] = _dedup_slug(n["normalized_slug"], n["abdm_supplier_sctid"], seen_sup_slugs)
            suppliers.append(n)
        except Exception as exc:
            quarantine.append({"source_table": "supplier", "external_record_id": str(row.get("id")), "error_message": str(exc), "raw_payload": row})
    counts["suppliers"] = len(suppliers)

    for r in _iter_tsv_rows(folder, "SubstanceMaster", 12):
        row = {
            "id": r[0],
            "name": r[1],
            "cas_number": _none_if_empty(r[2]),
            "unii": _none_if_empty(r[3]),
            "description": _none_if_empty(r[4]),
            "molecular_weight": _none_if_empty(r[5]),
            "toxicity": _none_if_empty(r[6]),
            "smiles": _none_if_empty(r[7]),
            "inchi": _none_if_empty(r[8]),
            "iupac_name": _none_if_empty(r[9]),
            "molecular_formula": _none_if_empty(r[10]),
            "last_updated_on": _parse_iso_date(r[11]),
        }
        stats["records_read"] += 1
        try:
            n = normalize_substance(row)
            n["ingredient_slug"] = _dedup_slug(n["ingredient_slug"], n["snomed_sctid"], seen_sub_slugs)
            sub_names_by_id[n["snomed_sctid"]] = n["ingredient_name"]
            substances.append(n)
        except Exception as exc:
            quarantine.append({"source_table": "substance", "external_record_id": str(row.get("id")), "error_message": str(exc), "raw_payload": row})
    counts["substances"] = len(substances)

    def _parse_generic_row(r: list[str]) -> tuple[dict[str, Any], list[int], list[int]]:
        sub_ids = [int(s) for s in r[2].split("+") if s.strip().isdigit()]
        r_ids = [int(s) for s in r[3].split("+") if s.strip().isdigit()]
        row = {
            "id": r[0],
            "name": r[1],
            "dose_form_id": _none_if_empty(r[4]),
            "therapeutic_role": _none_if_empty(r[5]),
            "indication": _none_if_empty(r[6]),
            "contraindication": _none_if_empty(r[7]),
            "drug_interaction": _none_if_empty(r[8]),
            "classification": _none_if_empty(r[9]),
            "source": _none_if_empty(r[10]),
            "last_updated_on": _parse_iso_date(r[11]),
        }
        return row, sub_ids, r_ids

    def _iter_clinical_drugs() -> Iterator[list[dict[str, Any]]]:
        batch: list[dict[str, Any]] = []
        for r in _iter_tsv_rows(folder, "GenericMaster", 12):
            row, sub_ids, r_ids = _parse_generic_row(r)
            stats["records_read"] += 1
            try:
                sub_names = [sub_names_by_id.get(sid, f"substance_{sid}") for sid in sub_ids]
                drug, _, _ = normalize_clinical_drug(
                    row, substance_names=sub_names, substance_ids=sub_ids, route_ids=r_ids
                )
                batch.append(drug)
                counts["clinical_drugs"] += 1
            except Exception as exc:
                quarantine.append({"source_table": "generic", "external_record_id": str(row.get("id")), "error_message": str(exc), "raw_payload": row})
                stats["quarantined"] = len(quarantine)
            if len(batch) >= batch_size:
                yield batch
                batch = []
        if batch:
            yield batch

    def _iter_cd_ingredients() -> Iterator[list[dict[str, Any]]]:
        batch: list[dict[str, Any]] = []
        for r in _iter_tsv_rows(folder, "GenericMaster", 12):
            row, sub_ids, r_ids = _parse_generic_row(r)
            try:
                sub_names = [sub_names_by_id.get(sid, f"substance_{sid}") for sid in sub_ids]
                _, ings, _ = normalize_clinical_drug(
                    row, substance_names=sub_names, substance_ids=sub_ids, route_ids=r_ids
                )
                batch.extend(ings)
                counts["clinical_drug_ingredients"] += len(ings)
            except Exception:
                continue
            if len(batch) >= batch_size:
                yield batch
                batch = []
        if batch:
            yield batch

    def _iter_cd_routes() -> Iterator[list[dict[str, Any]]]:
        batch: list[dict[str, Any]] = []
        for r in _iter_tsv_rows(folder, "GenericMaster", 12):
            row, sub_ids, r_ids = _parse_generic_row(r)
            try:
                sub_names = [sub_names_by_id.get(sid, f"substance_{sid}") for sid in sub_ids]
                drug, _, dedup_routes = normalize_clinical_drug(
                    row, substance_names=sub_names, substance_ids=sub_ids, route_ids=r_ids
                )
                for rid in dedup_routes:
                    batch.append({"abdm_generic_sctid": drug["abdm_generic_sctid"], "route_sctid": rid})
                    counts["clinical_drug_routes"] += 1
            except Exception:
                continue
            if len(batch) >= batch_size:
                yield batch
                batch = []
        if batch:
            yield batch

    def _parse_brand_row(r: list[str]) -> dict[str, Any]:
        return {
            "id": r[0],
            "name": r[1],
            "product_id": _none_if_empty(r[2]),
            "supplier_id": _none_if_empty(r[3]),
            "generic_id": _none_if_empty(r[4]),
            "license_number": _none_if_empty(r[5]),
            "license_status": _none_if_empty(r[6]),
            "excipient": _none_if_empty(r[7]),
            "last_updated_on": _parse_iso_date(r[8]),
        }

    def _iter_branded_drugs() -> Iterator[list[dict[str, Any]]]:
        batch: list[dict[str, Any]] = []
        for r in _iter_tsv_rows(folder, "BrandMaster", 9):
            row = _parse_brand_row(r)
            stats["records_read"] += 1
            try:
                b = normalize_brand(row)
                batch.append({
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
                counts["branded_drugs"] += 1
            except Exception as exc:
                quarantine.append({"source_table": "brand", "external_record_id": str(row.get("id")), "error_message": str(exc), "raw_payload": row})
                stats["quarantined"] = len(quarantine)
            if len(batch) >= batch_size:
                yield batch
                batch = []
        if batch:
            yield batch

    def _iter_presentations() -> Iterator[list[dict[str, Any]]]:
        batch: list[dict[str, Any]] = []
        for r in _iter_tsv_rows(folder, "BrandMaster", 9):
            row = _parse_brand_row(r)
            try:
                b = normalize_brand(row)
                batch.append({
                    "abdm_brand_sctid": b["abdm_brand_sctid"],
                    "abdm_generic_sctid": b["abdm_generic_sctid"],
                    "presentation_name": b["brand_drug_name"],
                    "pack_quantity": b["pack_quantity"],
                    "pack_unit": b["pack_unit"],
                    "raw_hash": b["raw_hash"],
                    "row_hash": sha256_json((b["abdm_brand_sctid"], b["brand_drug_name"], b["pack_quantity"], b["pack_unit"])),
                })
                counts["presentations"] += 1
            except Exception:
                continue
            if len(batch) >= batch_size:
                yield batch
                batch = []
        # Enforce quality gate on the final business resource BEFORE dlt commits to Postgres
        stats["quarantined"] = len(quarantine)
        stats["error_rate"] = round(len(quarantine) / max(stats["records_read"], 1), 6)
        if stats["records_read"] == 0 or (max_error_rate is not None and stats["error_rate"] > max_error_rate):
            raise SilverQualityGateError(
                f"ABDM Silver quality gate failed: read={stats['records_read']} quarantined={stats['quarantined']} error_rate={stats['error_rate']}",
                stats=stats,
            )
        if batch:
            yield batch

    with _SilverDb(dsn, silver_schema) as lock_db:
        lock_db.acquire_writer_lock()
        pipelines_dir = os.path.join(tempfile.gettempdir(), f"pharma_abdm_dlt_{silver_schema}")
        pipeline = dlt.pipeline(
            pipeline_name=f"pharma_abdm_silver_{silver_schema}",
            destination="postgres",
            dataset_name=silver_schema,
            pipelines_dir=pipelines_dir,
        )

        os.environ["EXTRACT__NEXT_ITEM_MODE"] = "fifo"
        resources = _make_abdm_resources(
            dose_forms=dose_forms,
            routes=routes,
            brand_families=brand_families,
            suppliers=suppliers,
            substances=substances,
            clinical_drugs=_iter_clinical_drugs,
            cd_ingredients=_iter_cd_ingredients,
            cd_routes=_iter_cd_routes,
            branded_drugs=_iter_branded_drugs,
            presentations=_iter_presentations,
            quarantine=lambda: iter(quarantine),
            include_quarantine=True,
        )
        run_kwargs: dict[str, Any] = {"loader_file_format": loader_file_format} if loader_file_format is not None else {}
        try:
            load_info = pipeline.run(resources, **run_kwargs)
        except Exception as exc:
            gate_exc = _unwrap_quality_gate(exc)
            if gate_exc is not None:
                _abort_pending_packages(pipeline)
                if quarantine:
                    @dlt.resource(name="abdm_quarantine", write_disposition="append", columns={"raw_payload": {"data_type": "json"}})
                    def _q_only():
                        yield from quarantine

                    pipeline.run([_q_only])
                raise gate_exc from exc
            raise
        load_info.raise_on_failed_jobs()

    logger.info("ABDM Silver dlt load complete: %s", stats)
    return stats


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Normalize ABDM *Master.txt from R2 or local dir into `silver_abdm.*` via dlt.")
    ap.add_argument("--pg-dsn", default=None)
    ap.add_argument("--data-dir", default=str(DEFAULT_ABDM_DIR))
    ap.add_argument("--use-r2", action="store_true")
    ap.add_argument("--silver-schema", default="silver_abdm")
    ap.add_argument("--max-error-rate", type=float, default=DEFAULT_MAX_ERROR_RATE)
    args = ap.parse_args()
    run_abdm_silver(
        pg_dsn=args.pg_dsn,
        data_dir=args.data_dir,
        use_r2_source=args.use_r2,
        silver_schema=args.silver_schema,
        max_error_rate=args.max_error_rate,
    )


if __name__ == "__main__":
    main()
