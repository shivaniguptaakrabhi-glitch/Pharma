"""Gold v2 database bootstrap & orchestrator: merges ABDM, Tata 1mg, and Hospital Silver into Gold v2.

Leaves source databases (abdm_drugs, pharma_db) strictly read-only.
"""

from __future__ import annotations

import argparse
import logging
import os
from typing import Any

from dotenv import load_dotenv
import psycopg
from psycopg import sql

from gold.builders.v2_abdm_loader import _load_abdm, _load_abdm_from_silver
from gold.builders.v2_common import (
    BATCH_ABDM_ID,
    BATCH_ONEMG_ID,
    DEMO_TENANT_CODE,
    DEMO_TENANT_ID,
    DEMO_TENANT_NAME,
    SOURCE_ABDM_ID,
    SOURCE_HOSP_A_ID,
    SOURCE_ONEMG_ID,
    _ABDM_STRENGTH_RE,
    _BATCH_SIZE,
    _INORGANIC_CATIONS_RE,
    _NS,
    _SALT_SUFFIX_RE,
    _SLUG_RE,
    _base_substance,
    _bump_cache_epoch_after_gold_publish,
    _db_name_from_dsn,
    _ensure_database_exists,
    _executemany_batched,
    _extract_abdm_strengths,
    _form_family,
    _match_abdm_clinical_drug,
    _norm_unit,
    _release_tag,
    _resolve_snomed_substance_aliases,
    _seed_governance,
    _sha256_row,
    _sha256_text,
    _slug,
    _swap_db,
    _table_exists,
)
from gold.builders.v2_hospital_loader import _load_hospital_from_silver
from gold.builders.v2_onemg_loader import _load_onemg
from gold.ops.migrate import apply_migrations

load_dotenv()
logger = logging.getLogger(__name__)


def sync_gold_v2_from_silver(
    *,
    dsn: str,
    silver_abdm_schema: str = "silver_abdm",
    silver_hospital_schema: str = "silver_hospital",
    onemg_dsn: str | None = None,
    run_id: str | None = None,
    artifact_uri: str | None = None,
) -> dict[str, Any]:
    """Dagster-native Gold v2 sync reading `silver_abdm.*`, `silver_hospital.*`, and Tata 1mg Gold v1/Silver."""
    mig_res = apply_migrations(dsn=dsn, gold_schema="gold", version="v2")
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE INDEX IF NOT EXISTS idx_presentations_name_trgm ON gold.presentations USING GIN (presentation_name gin_trgm_ops)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_cw_presentation_id ON gold.canonical_crosswalk (presentation_id) WHERE presentation_id IS NOT NULL")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_cw_clinical_drug_id ON gold.canonical_crosswalk (clinical_drug_id) WHERE clinical_drug_id IS NOT NULL")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_cw_branded_drug_id ON gold.canonical_crosswalk (branded_drug_id) WHERE branded_drug_id IS NOT NULL")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_pres_branded_drug_id ON gold.presentations (branded_drug_id) WHERE branded_drug_id IS NOT NULL")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_source_offers_source_pres ON gold.source_offers (source_id, presentation_id)")
            _seed_governance(cur)
        conn.commit()

        abdm_maps = _load_abdm_from_silver(
            conn,
            silver_abdm_schema=silver_abdm_schema,
            run_id=run_id,
            artifact_uri=artifact_uri,
        )
        if _table_exists(conn, "gold", "medicines"):
            _load_onemg(conn, onemg_dsn or dsn, abdm_maps, run_id=run_id, artifact_uri=artifact_uri)
        hospital_loaded = _load_hospital_from_silver(
            conn,
            abdm_maps,
            silver_hospital_schema=silver_hospital_schema,
            run_id=run_id,
            artifact_uri=artifact_uri,
        )
        metrics = compute_gold_v2_quality_metrics(conn)

    cache_invalidated = _bump_cache_epoch_after_gold_publish()
    return {
        "migrations_applied": mig_res.get("applied", []),
        "abdm_clinical_drugs_loaded": len(abdm_maps["cd_by_sctid"]),
        "hospital_items_loaded": hospital_loaded,
        "cache_invalidated": cache_invalidated,
        **metrics,
    }


def compute_gold_v2_quality_metrics(conn: psycopg.Connection) -> dict[str, Any]:
    """Compute Gold v2 auto-link rate, presentation counts, and integrity alerts (PDF §12/§13)."""
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM gold.presentations")
        total_pres = int(cur.fetchone()[0])
        cur.execute(
            """
            SELECT
                count(*) FILTER (
                    WHERE s.source_code = 'tata_1mg'
                      AND cw.verification_status IN ('auto_approved', 'approved')
                      AND cw.match_method <> 'source_self_presentation'
                      AND cd.abdm_generic_sctid IS NOT NULL
                ) AS verified_1mg,
                count(*) FILTER (WHERE s.source_code = 'tata_1mg') AS total_1mg,
                count(*) FILTER (WHERE cw.verification_status = 'pending_review') AS unreviewed_total
            FROM gold.canonical_crosswalk cw
            JOIN gold.source_medicine_records smr ON smr.source_record_uuid = cw.source_record_uuid
            JOIN gold.sources s ON s.source_id = smr.source_id
            LEFT JOIN gold.presentations p ON p.presentation_id = cw.presentation_id
            LEFT JOIN gold.clinical_drugs cd ON cd.clinical_drug_id = COALESCE(cw.clinical_drug_id, p.clinical_drug_id)
            WHERE cw.mapping_validity_status = 'current'
            """
        )
        verified_1mg, total_1mg, unreviewed_total = [int(x or 0) for x in cur.fetchone()]
        cur.execute(
            """
            SELECT count(*)
            FROM gold.canonical_crosswalk cw
            WHERE cw.mapping_validity_status = 'current'
              AND cw.clinical_drug_id IS NOT NULL
              AND NOT EXISTS (SELECT 1 FROM gold.clinical_drugs cd WHERE cd.clinical_drug_id = cw.clinical_drug_id)
            """
        )
        orphan_crosswalks = int(cur.fetchone()[0])

    auto_link_rate = round(verified_1mg / total_1mg, 4) if total_1mg > 0 else 0.0
    alerts: list[str] = []
    if total_pres == 0:
        alerts.append("gold_v2_empty_presentations")
    if orphan_crosswalks > 0:
        alerts.append(f"orphan_crosswalks:{orphan_crosswalks}")
    if total_1mg > 0 and auto_link_rate < 0.30:
        alerts.append(f"low_auto_link_rate:{auto_link_rate}")

    return {
        "total_presentations": total_pres,
        "verified_1mg_crosswalks": verified_1mg,
        "total_1mg_crosswalks": total_1mg,
        "unreviewed_crosswalks": unreviewed_total,
        "auto_link_rate": auto_link_rate,
        "orphan_crosswalks": orphan_crosswalks,
        "alerts": alerts,
        "passed": total_pres > 0 and orphan_crosswalks == 0,
    }


def build_gold_v2(
    *,
    target_dsn: str,
    abdm_dsn: str,
    onemg_dsn: str,
    create_db: bool = False,
) -> dict[str, int]:
    """Create (optional), migrate to Gold v2 (0005..0012), seed governance, and load ABDM + Tata 1mg."""
    if create_db:
        _ensure_database_exists(target_dsn)

    mig_res = apply_migrations(dsn=target_dsn, gold_schema="gold", version="v2")
    logger.info("Gold v2 migrations applied: %s", mig_res)

    with psycopg.connect(target_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "CREATE INDEX IF NOT EXISTS idx_presentations_name_trgm "
                "ON gold.presentations USING GIN (presentation_name gin_trgm_ops)"
            )
            cur.execute("CREATE INDEX IF NOT EXISTS idx_cw_presentation_id ON gold.canonical_crosswalk (presentation_id) WHERE presentation_id IS NOT NULL")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_cw_clinical_drug_id ON gold.canonical_crosswalk (clinical_drug_id) WHERE clinical_drug_id IS NOT NULL")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_cw_branded_drug_id ON gold.canonical_crosswalk (branded_drug_id) WHERE branded_drug_id IS NOT NULL")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_pres_branded_drug_id ON gold.presentations (branded_drug_id) WHERE branded_drug_id IS NOT NULL")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_source_offers_source_pres ON gold.source_offers (source_id, presentation_id)")
            _seed_governance(cur)
        conn.commit()

        abdm_maps = _load_abdm(conn, abdm_dsn)
        _load_onemg(conn, onemg_dsn, abdm_maps)

        counts: dict[str, int] = {}
        with conn.cursor() as cur:
            for tbl in (
                "tenants",
                "sources",
                "ingestion_batches",
                "source_medicine_records",
                "dose_forms",
                "routes_of_administration",
                "brand_families",
                "parties",
                "ingredients",
                "clinical_drugs",
                "clinical_drug_routes",
                "clinical_drug_ingredients",
                "branded_drugs",
                "presentations",
                "canonical_crosswalk",
                "presentation_images",
                "source_offers",
                "clinical_drug_uses",
                "clinical_drug_warnings",
                "clinical_drug_side_effects",
                "clinical_drug_food_interactions",
                "clinical_drug_interactions",
                "clinical_drug_safety_advice",
            ):
                cur.execute(sql.SQL("SELECT count(*) FROM gold.{}").format(sql.Identifier(tbl)))
                counts[tbl] = int(cur.fetchone()[0])
    _bump_cache_epoch_after_gold_publish()
    return counts



def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    base_dsn = os.getenv("DATABASE_URL") or os.getenv("DESTINATION__POSTGRES__CREDENTIALS")
    parser = argparse.ArgumentParser(description="Build standalone Gold v2 database from ABDM + Tata 1mg DBs.")
    parser.add_argument("--target-dsn", default=_swap_db(base_dsn, "pharma_gold_v2_test") if base_dsn else None)
    parser.add_argument("--abdm-dsn", default=_swap_db(base_dsn, "abdm_drugs") if base_dsn else None)
    parser.add_argument("--onemg-dsn", default=_swap_db(base_dsn, "pharma_db") if base_dsn else None)
    parser.add_argument("--create-db", action="store_true", help="Create target database if it does not exist.")
    args = parser.parse_args()

    if not args.target_dsn or not args.abdm_dsn or not args.onemg_dsn:
        raise SystemExit("Missing Postgres DSN(s): set DATABASE_URL in .env or pass --target-dsn / --abdm-dsn / --onemg-dsn.")

    counts = build_gold_v2(
        target_dsn=args.target_dsn,
        abdm_dsn=args.abdm_dsn,
        onemg_dsn=args.onemg_dsn,
        create_db=args.create_db,
    )
    print("\n=== Gold v2 Row Counts ===")
    for k, v in counts.items():
        print(f"  gold.{k}: {v}")


if __name__ == "__main__":
    main()
