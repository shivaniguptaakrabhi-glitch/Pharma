"""Gold v2 database bootstrap & loader: merges ABDM (abdm_drugs) + Tata 1mg (pharma_db.gold v1)
into a standalone Gold v2 PostgreSQL database (default: pharma_gold_v2_test).

Leaves both source databases (abdm_drugs, pharma_db) strictly read-only.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
import os
import re
import time
from typing import Any
from urllib.parse import urlparse, urlunparse
import uuid

from dotenv import load_dotenv
import psycopg
from psycopg import sql

from gold.ops.migrate import apply_migrations
from silver.normalization.abdm_normalize import parse_abdm_multi_ingredient_strengths

load_dotenv()
logger = logging.getLogger(__name__)

_NS = uuid.UUID("7f3d5f1c-5b2e-4f19-9a0b-1c8e2d3f4a5b")

DEMO_TENANT_ID = "11111111-1111-1111-1111-111111111111"
DEMO_TENANT_CODE = "hospital-a"
DEMO_TENANT_NAME = "Hospital A Demo"

SOURCE_ABDM_ID = str(uuid.uuid5(_NS, "source:abdm"))
SOURCE_ONEMG_ID = str(uuid.uuid5(_NS, "source:tata_1mg"))
SOURCE_HOSP_A_ID = str(uuid.uuid5(_NS, "source:hospital_a"))

BATCH_ABDM_ID = str(uuid.uuid5(_NS, "batch:abdm:initial_v2"))
BATCH_ONEMG_ID = str(uuid.uuid5(_NS, "batch:tata_1mg:initial_v2"))

_SLUG_RE = re.compile(r"[^a-z0-9]+")
_BATCH_SIZE = 2000

_SALT_SUFFIX_RE = re.compile(
    r"\b(?:hydrochloride|hcl|sodium|potassium|calcium|magnesium|maleate|tartrate|"
    r"fumarate|mesylate|oxalate|succinate|besylate|phosphate|sulfate|sulphate|"
    r"acetate|nitrate|citrate|bromide|chloride|dihydrate|monohydrate|trihydrate|"
    r"anhydrous|tromethamine|clavulanate|pivoxil|axetil|proxetil|palmitate|"
    r"stearate|succinate|propionate|valerate|furoate|dipropionate|ip|bp|usp)\b",
    re.I,
)
_ABDM_STRENGTH_RE = re.compile(
    r"(\d+(?:\.\d+)?)\s*(mg|mcg|microgram|micrograms|g|gm|gram|grams|iu|ml|%|units?)\b",
    re.I,
)


def _base_substance(name: str | None) -> str:
    if not name:
        return ""
    s = re.sub(r"\([^)]*\)", " ", name.lower())
    s = _SALT_SUFFIX_RE.sub(" ", s)
    return _SLUG_RE.sub(" ", s).strip()


def _form_family(text: str | None) -> str:
    t = (text or "").lower()
    for fam in ("tablet", "capsule", "injection", "syrup", "suspension", "solution", "drops", "cream", "ointment", "gel", "inhaler", "powder", "spray"):
        if fam in t:
            return fam
    return ""


def _release_tag(text: str | None) -> str:
    t = (text or "").lower()
    if any(k in t for k in ("prolonged-release", "prolonged release", "extended-release", "extended release", "sustained-release", "sustained release")):
        return "sr"
    if re.search(r"\b(sr|er|xr|cr|pr|xl)\b", t):
        return "sr"
    if any(k in t for k in ("gastro-resistant", "gastro resistant", "delayed-release", "delayed release", "enteric")):
        return "dr"
    if re.search(r"\b(dr|ec)\b", t):
        return "dr"
    if "dispersible" in t or re.search(r"\b(dt|md|odt)\b", t):
        return "dt"
    if "chewable" in t:
        return "chewable"
    return "ir"


def _extract_abdm_strengths(generic_name: str | None) -> list[tuple[float, str]]:
    out: list[tuple[float, str]] = []
    for num_s, unit_s in _ABDM_STRENGTH_RE.findall(generic_name or ""):
        nv, nu, mg = _norm_unit(float(num_s), unit_s)
        if mg is not None:
            out.append((round(mg, 4), "mg"))
        elif nv is not None and nu:
            out.append((round(nv, 4), nu))
    return sorted(out)


def _slug(text: str | None, fallback: str) -> str:
    if not text:
        return fallback
    s = _SLUG_RE.sub("-", text.strip().lower()).strip("-")
    return s or fallback


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _sha256_row(obj: Any) -> str:
    return _sha256_text(json.dumps(obj, sort_keys=True, default=str, ensure_ascii=False))


def _swap_db(dsn: str, db_name: str) -> str:
    parsed = urlparse(dsn)
    return urlunparse(parsed._replace(path=f"/{db_name}"))


def _db_name_from_dsn(dsn: str) -> str:
    return urlparse(dsn).path.lstrip("/") or "postgres"


def _ensure_database_exists(target_dsn: str) -> None:
    target_db = _db_name_from_dsn(target_dsn)
    admin_dsn = _swap_db(target_dsn, "postgres")
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (target_db,))
            if cur.fetchone() is None:
                logger.info("Creating database %s...", target_db)
                cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(target_db)))
            else:
                logger.info("Database %s already exists.", target_db)


def _norm_unit(value: Any, unit: str | None) -> tuple[float | None, str | None, float | None]:
    """Return (normalized_value, normalized_unit, strength_mg) without forcing non-mass units to mg."""
    if value is None:
        return None, (unit.strip().lower() if unit else None), None
    val = float(value)
    u = (unit or "").strip().lower().replace("µ", "mc").replace("μ", "mc")
    if u in {"mg", "milligram", "milligrams"}:
        return val, "mg", val
    if u in {"g", "gm", "gram", "grams"}:
        mg = val * 1000.0
        return mg, "mg", mg
    if u in {"mcg", "ug", "microgram", "micrograms"}:
        mg = val / 1000.0
        return mg, "mg", mg
    if u in {"kg", "kilogram", "kilograms"}:
        mg = val * 1_000_000.0
        return mg, "mg", mg
    return val, (u or None), None


def _executemany_batched(cur: psycopg.Cursor, query: str, rows: list[tuple[Any, ...]], label: str) -> None:
    if not rows:
        logger.info("  [%s] 0 rows", label)
        return
    t0 = time.perf_counter()
    for i in range(0, len(rows), _BATCH_SIZE):
        cur.executemany(query, rows[i : i + _BATCH_SIZE])
    logger.info("  [%s] %d rows in %.2fs", label, len(rows), time.perf_counter() - t0)


def _seed_governance(cur: psycopg.Cursor) -> None:
    """Seed minimal tenant, memberships, sources, policies, entitlements, and batches."""
    cur.execute(
        """
        INSERT INTO gold.tenants (tenant_id, tenant_code, tenant_name, tenant_type, status)
        VALUES (%s, %s, %s, 'hospital', 'active')
        ON CONFLICT (tenant_id) DO NOTHING
        """,
        (DEMO_TENANT_ID, DEMO_TENANT_CODE, DEMO_TENANT_NAME),
    )
    cur.execute(
        """
        INSERT INTO gold.tenant_settings (tenant_id, default_currency, candidate_matching_policy, show_unverified_crosswalks, api_freshness_ttl_hours)
        VALUES (%s, 'INR', 'strict_clinical_drug', FALSE, 24)
        ON CONFLICT (tenant_id) DO NOTHING
        """,
        (DEMO_TENANT_ID,),
    )
    members = [
        (DEMO_TENANT_ID, "alice@hospital-a.org", "tenant_admin", ["public_catalog", "commercial_licensed", "restricted"]),
        (DEMO_TENANT_ID, "mcp-service@hospital.local", "reader", ["public_catalog", "commercial_licensed"]),
    ]
    cur.executemany(
        """
        INSERT INTO gold.tenant_memberships (tenant_id, user_subject, role, allowed_classifications, is_active, verified_at)
        VALUES (%s, %s, %s, %s, TRUE, NOW())
        ON CONFLICT (tenant_id, user_subject) DO NOTHING
        """,
        members,
    )

    sources = [
        (SOURCE_ABDM_ID, "abdm", "ABDM Drug Registry", "national_registry", None, "global", 10),
        (SOURCE_ONEMG_ID, "tata_1mg", "Tata 1mg Catalogue", "commercial_catalog", None, "licensed", 30),
        (SOURCE_HOSP_A_ID, "hospital_a", "Hospital A Local Formulary", "hospital_local", DEMO_TENANT_ID, "tenant_private", 5),
    ]
    cur.executemany(
        """
        INSERT INTO gold.sources (source_id, source_code, source_name, source_type, owner_tenant_id, visibility_scope, trust_priority, is_active)
        VALUES (%s, %s, %s, %s, %s, %s, %s, TRUE)
        ON CONFLICT (source_id) DO NOTHING
        """,
        sources,
    )

    policies = [
        (SOURCE_ABDM_ID, True, True, True, "soft_supersede"),
        (SOURCE_ONEMG_ID, False, True, True, "soft_supersede"),
        (SOURCE_HOSP_A_ID, False, True, True, "soft_supersede"),
    ]
    cur.executemany(
        """
        INSERT INTO gold.source_policies (source_id, redistribution_allowed, clinical_display_allowed, commercial_display_allowed, deletion_policy)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (source_id) DO NOTHING
        """,
        policies,
    )

    entitlements = [
        (DEMO_TENANT_ID, SOURCE_ABDM_ID, True, ["public_catalog", "commercial_licensed"]),
        (DEMO_TENANT_ID, SOURCE_ONEMG_ID, True, ["public_catalog", "commercial_licensed"]),
        (DEMO_TENANT_ID, SOURCE_HOSP_A_ID, True, ["public_catalog", "commercial_licensed", "restricted"]),
    ]
    cur.executemany(
        """
        INSERT INTO gold.tenant_source_entitlements (tenant_id, source_id, is_allowed, allowed_classifications)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (tenant_id, source_id) DO NOTHING
        """,
        entitlements,
    )

    batches = [
        (BATCH_ABDM_ID, SOURCE_ABDM_ID, None, "abdm_drugs_pg_snapshot", "India Edition", "snapshot", "build_tables_v2_abdm"),
        (BATCH_ONEMG_ID, SOURCE_ONEMG_ID, None, "pharma_db_gold_v1_537", None, None, "build_tables_v2_onemg"),
    ]
    cur.executemany(
        """
        INSERT INTO gold.ingestion_batches (batch_id, source_id, tenant_id, source_version, snomed_edition, snomed_release_version, pipeline_run_id)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (batch_id) DO NOTHING
        """,
        batches,
    )


def _load_abdm(target_conn: psycopg.Connection, abdm_dsn: str) -> dict[str, Any]:
    """Load abdm_drugs.public.* into Gold v2 and return lookup maps for Tata 1mg alignment."""
    logger.info("Loading ABDM from %s ...", _db_name_from_dsn(abdm_dsn))
    maps: dict[str, Any] = {
        "dose_form_by_name": {},
        "party_by_slug": {},
        "ingredient_by_slug": {},
        "abdm_cd_index": defaultdict(list),
    }

    with psycopg.connect(abdm_dsn) as src_conn, src_conn.cursor() as src, target_conn.cursor() as dst:
        # 1. dose_forms
        src.execute("SELECT id, name FROM public.dose_form ORDER BY id")
        dose_form_uuid_by_sctid: dict[int, str] = {}
        dose_form_name_by_sctid: dict[int, str] = {}
        rows = []
        for sctid, name in src.fetchall():
            uid = str(uuid.uuid5(_NS, f"abdm:dose_form:{sctid}"))
            dose_form_uuid_by_sctid[sctid] = uid
            clean_name = (name or f"Dose Form {sctid}").strip()
            dose_form_name_by_sctid[sctid] = clean_name
            maps["dose_form_by_name"].setdefault(clean_name.lower(), uid)
            rows.append((uid, sctid, clean_name, "India Edition", "snapshot", True, SOURCE_ABDM_ID, BATCH_ABDM_ID))
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.dose_forms (dose_form_id, snomed_sctid, name, snomed_edition, snomed_release_version, snomed_is_active, source_id, batch_id)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (snomed_sctid) DO NOTHING
            """,
            rows,
            "abdm.dose_forms",
        )
        target_conn.commit()

        # 2. routes_of_administration
        src.execute("SELECT id, name FROM public.route_of_administration ORDER BY id")
        route_uuid_by_sctid: dict[int, str] = {}
        rows = []
        for sctid, name in src.fetchall():
            uid = str(uuid.uuid5(_NS, f"abdm:route:{sctid}"))
            route_uuid_by_sctid[sctid] = uid
            rows.append((uid, sctid, (name or f"Route {sctid}").strip(), "India Edition", "snapshot", True, SOURCE_ABDM_ID, BATCH_ABDM_ID))
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.routes_of_administration (route_id, snomed_sctid, name, snomed_edition, snomed_release_version, snomed_is_active, source_id, batch_id)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (snomed_sctid) DO NOTHING
            """,
            rows,
            "abdm.routes_of_administration",
        )
        target_conn.commit()

        # 3. brand_families (product)
        src.execute("SELECT id, name FROM public.product ORDER BY id")
        family_uuid_by_sctid: dict[int, str] = {}
        rows = []
        for sctid, name in src.fetchall():
            uid = str(uuid.uuid5(_NS, f"abdm:product:{sctid}"))
            family_uuid_by_sctid[sctid] = uid
            rows.append((uid, sctid, (name or f"Product {sctid}").strip(), SOURCE_ABDM_ID, BATCH_ABDM_ID))
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.brand_families (brand_family_id, abdm_product_sctid, family_name, source_id, batch_id)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (abdm_product_sctid) DO NOTHING
            """,
            rows,
            "abdm.brand_families",
        )
        target_conn.commit()

        # 4. parties (supplier)
        src.execute("SELECT id, name, country FROM public.supplier ORDER BY id")
        party_uuid_by_sctid: dict[int, str] = {}
        used_party_slugs: set[str] = set()
        rows = []
        for sctid, name, country in src.fetchall():
            uid = str(uuid.uuid5(_NS, f"abdm:supplier:{sctid}"))
            party_uuid_by_sctid[sctid] = uid
            clean_name = (name or f"Supplier {sctid}").strip()
            slug = _slug(clean_name, f"supplier-{sctid}")
            if slug in used_party_slugs:
                slug = f"{slug}-{sctid}"
            used_party_slugs.add(slug)
            maps["party_by_slug"].setdefault(slug, uid)
            rows.append((uid, sctid, clean_name, slug, country, SOURCE_ABDM_ID, BATCH_ABDM_ID))
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.parties (party_id, abdm_supplier_sctid, party_name, normalized_slug, country, source_id, batch_id)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (abdm_supplier_sctid) DO NOTHING
            """,
            rows,
            "abdm.parties",
        )
        target_conn.commit()

        # 5. ingredients (substance)
        src.execute(
            """
            SELECT id, name, cas_number, unii, description, molecular_weight, toxicity,
                   smiles, inchi, iupac_name, molecular_formula
            FROM public.substance
            ORDER BY id
            """
        )
        ing_uuid_by_sctid: dict[int, str] = {}
        ing_name_by_sctid: dict[int, str] = {}
        used_ing_slugs: set[str] = set()
        rows = []
        for sctid, name, cas, unii, desc, mw, tox, smiles, inchi, iupac, formula in src.fetchall():
            uid = str(uuid.uuid5(_NS, f"abdm:substance:{sctid}"))
            ing_uuid_by_sctid[sctid] = uid
            clean_name = (name or f"Substance {sctid}").strip()
            ing_name_by_sctid[sctid] = clean_name
            slug = _slug(clean_name, f"substance-{sctid}")
            if slug in used_ing_slugs:
                slug = f"{slug}-{sctid}"
            used_ing_slugs.add(slug)
            maps["ingredient_by_slug"].setdefault(slug, uid)
            rows.append(
                (uid, sctid, clean_name, slug, "India Edition", "snapshot", True, cas, unii, formula, mw, smiles, inchi, iupac, desc, tox, SOURCE_ABDM_ID, BATCH_ABDM_ID)
            )
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.ingredients (
                ingredient_id, snomed_sctid, ingredient_name, ingredient_slug,
                snomed_edition, snomed_release_version, snomed_is_active,
                cas_number, unii, molecular_formula, molecular_weight,
                smiles, inchi, iupac_name, description, toxicity, source_id, batch_id
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (snomed_sctid) DO NOTHING
            """,
            rows,
            "abdm.ingredients",
        )
        target_conn.commit()

        # Pre-count ingredients per generic
        src.execute("SELECT generic_id, substance_id FROM public.generic_substance ORDER BY generic_id, substance_id")
        gs_by_generic: dict[int, list[int]] = defaultdict(list)
        for gid, sid in src.fetchall():
            if sid in ing_uuid_by_sctid:
                gs_by_generic[gid].append(sid)

        # 6. clinical_drugs (generic)
        src.execute(
            """
            SELECT id, name, dose_form_id, therapeutic_role, indication,
                   contraindication, classification, source
            FROM public.generic
            ORDER BY id
            """
        )
        cd_uuid_by_sctid: dict[int, str] = {}
        cd_rows = []
        smr_rows = []
        cw_rows = []
        for sctid, name, df_id, role, ind, contra, cls, reg_src in src.fetchall():
            uid = str(uuid.uuid5(_NS, f"abdm:generic:{sctid}"))
            cd_uuid_by_sctid[sctid] = uid
            clean_name = (name or f"Generic {sctid}").strip()
            sids = gs_by_generic.get(sctid, [])
            base_key = tuple(sorted(_base_substance(ing_name_by_sctid.get(sid, "")) for sid in sids if sid in ing_name_by_sctid))
            if base_key:
                df_name = dose_form_name_by_sctid.get(df_id, "") if df_id is not None else ""
                maps["abdm_cd_index"][base_key].append(
                    (
                        uid,
                        sctid,
                        clean_name,
                        _form_family(df_name or clean_name),
                        _release_tag(f"{df_name} {clean_name}"),
                        _extract_abdm_strengths(clean_name),
                    )
                )
            raw_hash = _sha256_row({"id": sctid, "name": clean_name, "dose_form_id": df_id})
            cd_rows.append(
                (
                    uid, sctid, clean_name, "India Edition", "snapshot", True,
                    len(gs_by_generic.get(sctid, [])),
                    dose_form_uuid_by_sctid.get(df_id) if df_id is not None else None,
                    role, ind, contra, cls, reg_src, SOURCE_ABDM_ID, BATCH_ABDM_ID,
                )
            )
            smr_uuid = str(uuid.uuid5(_NS, f"smr:abdm:clinical_drug:{sctid}"))
            smr_rows.append((smr_uuid, None, SOURCE_ABDM_ID, str(sctid), "clinical_drug", BATCH_ABDM_ID, "snapshot", raw_hash))
            cw_uuid = str(uuid.uuid5(_NS, f"cw:abdm:clinical_drug:{sctid}"))
            cw_rows.append((cw_uuid, smr_uuid, None, SOURCE_ABDM_ID, "clinical_drug", uid, "built_in_sctid", 1.0, "auto_approved", BATCH_ABDM_ID, raw_hash))

        _executemany_batched(
            dst,
            """
            INSERT INTO gold.clinical_drugs (
                clinical_drug_id, abdm_generic_sctid, canonical_name,
                snomed_edition, snomed_release_version, snomed_is_active,
                ingredient_count, dose_form_id, therapeutic_role, indication,
                contraindication, abdm_classification, regulatory_source,
                source_id, batch_id
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (abdm_generic_sctid) DO UPDATE SET
                canonical_name = EXCLUDED.canonical_name,
                ingredient_count = EXCLUDED.ingredient_count,
                dose_form_id = EXCLUDED.dose_form_id,
                therapeutic_role = EXCLUDED.therapeutic_role,
                indication = EXCLUDED.indication,
                contraindication = EXCLUDED.contraindication,
                abdm_classification = EXCLUDED.abdm_classification,
                regulatory_source = EXCLUDED.regulatory_source,
                batch_id = EXCLUDED.batch_id
            """,
            cd_rows,
            "abdm.clinical_drugs",
        )
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.source_medicine_records (
                source_record_uuid, tenant_id, source_id, external_record_id,
                entity_scope, batch_id, source_version, raw_hash
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (source_record_uuid) DO UPDATE SET
                batch_id = EXCLUDED.batch_id,
                source_version = EXCLUDED.source_version,
                raw_hash = EXCLUDED.raw_hash
            """,
            smr_rows,
            "abdm.source_medicine_records(clinical_drugs)",
        )
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.canonical_crosswalk (
                crosswalk_id, source_record_uuid, tenant_id, source_id,
                entity_type, clinical_drug_id, match_method, confidence_score,
                verification_status, batch_id, row_hash
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (crosswalk_id) DO NOTHING
            """,
            cw_rows,
            "abdm.canonical_crosswalk(clinical_drugs)",
        )
        target_conn.commit()

        # 7. clinical_drug_routes
        src.execute("SELECT generic_id, route_id FROM public.generic_route ORDER BY generic_id, route_id")
        r_rows = []
        seen_gr: set[tuple[str, str]] = set()
        for gid, rid in src.fetchall():
            cd_u = cd_uuid_by_sctid.get(gid)
            rt_u = route_uuid_by_sctid.get(rid)
            if cd_u and rt_u and (cd_u, rt_u) not in seen_gr:
                seen_gr.add((cd_u, rt_u))
                r_rows.append((cd_u, rt_u, SOURCE_ABDM_ID, BATCH_ABDM_ID))
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.clinical_drug_routes (clinical_drug_id, route_id, source_id, batch_id)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (clinical_drug_id, route_id) DO NOTHING
            """,
            r_rows,
            "abdm.clinical_drug_routes",
        )

        # 8. clinical_drug_ingredients
        cdi_rows = []
        for gid, sids in gs_by_generic.items():
            cd_u = cd_uuid_by_sctid.get(gid)
            if not cd_u:
                continue
            seen_s: set[int] = set()
            order = 0
            for sid in sids:
                if sid in seen_s:
                    continue
                seen_s.add(sid)
                order += 1
                cdi_rows.append((cd_u, ing_uuid_by_sctid[sid], order, ing_name_by_sctid[sid], SOURCE_ABDM_ID, BATCH_ABDM_ID))
        with target_conn.cursor() as cur_tmp:
            cur_tmp.execute(
                "CREATE TEMP TABLE IF NOT EXISTS _tmp_abdm_cdi (clinical_drug_id uuid, ingredient_id uuid) ON COMMIT DROP"
            )
            cur_tmp.execute("TRUNCATE _tmp_abdm_cdi")
            _executemany_batched(
                cur_tmp,
                "INSERT INTO _tmp_abdm_cdi (clinical_drug_id, ingredient_id) VALUES (%s, %s)",
                [(r[0], r[1]) for r in cdi_rows],
                "abdm.tmp_cdi",
            )
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.clinical_drug_ingredients (
                clinical_drug_id, ingredient_id, ingredient_order, ingredient_name, source_id, batch_id
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (clinical_drug_id, ingredient_id) DO UPDATE SET
                ingredient_order = EXCLUDED.ingredient_order,
                ingredient_name = EXCLUDED.ingredient_name,
                batch_id = EXCLUDED.batch_id
            """,
            cdi_rows,
            "abdm.clinical_drug_ingredients",
        )
        dst.execute(
            """
            DELETE FROM gold.clinical_drug_ingredients cdi
            WHERE cdi.source_id = %s
              AND EXISTS (SELECT 1 FROM _tmp_abdm_cdi t WHERE t.clinical_drug_id = cdi.clinical_drug_id)
              AND NOT EXISTS (
                  SELECT 1 FROM _tmp_abdm_cdi t
                  WHERE t.clinical_drug_id = cdi.clinical_drug_id
                    AND t.ingredient_id = cdi.ingredient_id
              )
            """,
            (SOURCE_ABDM_ID,),
        )
        target_conn.commit()

        # 9. branded_drugs + base presentations (only where generic_id exists so clinical_drug_id is NOT NULL)
        src.execute(
            """
            SELECT id, name, product_id, supplier_id, generic_id, license_number, license_status, excipient
            FROM public.brand
            ORDER BY id
            """
        )
        bd_rows = []
        pres_rows = []
        for sctid, name, prod_id, sup_id, gen_id, lic_no, lic_status, excip in src.fetchall():
            cd_u = cd_uuid_by_sctid.get(gen_id) if gen_id is not None else None
            bf_u = family_uuid_by_sctid.get(prod_id) if prod_id is not None else None
            sup_u = party_uuid_by_sctid.get(sup_id) if sup_id is not None else None
            bd_u = str(uuid.uuid5(_NS, f"abdm:brand:{sctid}"))
            clean_name = (name or f"Brand {sctid}").strip()
            bd_rows.append((bd_u, sctid, cd_u, bf_u, sup_u, clean_name, lic_no, lic_status, excip, SOURCE_ABDM_ID, BATCH_ABDM_ID))
            if cd_u is not None:
                p_u = str(uuid.uuid5(_NS, f"abdm:presentation:{sctid}"))
                pres_rows.append((p_u, cd_u, bd_u, sup_u, clean_name, SOURCE_ABDM_ID, BATCH_ABDM_ID))

        _executemany_batched(
            dst,
            """
            INSERT INTO gold.branded_drugs (
                branded_drug_id, abdm_brand_sctid, clinical_drug_id, brand_family_id,
                supplier_id, brand_drug_name, license_number, license_status, excipient,
                source_id, batch_id
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (abdm_brand_sctid) DO NOTHING
            """,
            bd_rows,
            "abdm.branded_drugs",
        )
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.presentations (
                presentation_id, clinical_drug_id, branded_drug_id, manufacturer_id,
                presentation_name, source_id, batch_id
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (presentation_id) DO NOTHING
            """,
            pres_rows,
            "abdm.presentations",
        )
        target_conn.commit()

    return maps


def _resolve_snomed_substance_aliases(
    target_conn: psycopg.Connection,
    unmatched_names: list[str],
    abdm_ing_by_sctid: dict[int, str],
) -> dict[str, int]:
    """Delegate SNOMED CT substance alias resolution to silver.normalization.snomed_mapping."""
    from silver.normalization.snomed_mapping import resolve_snomed_substance_aliases

    return resolve_snomed_substance_aliases(
        target_conn,
        unmatched_names,
        abdm_ing_by_sctid,
        source_abdm_id=SOURCE_ABDM_ID,
        executemany_fn=_executemany_batched,
    )


def _match_abdm_clinical_drug(
    abdm_cd_index: dict[tuple[str, ...], list[tuple[str, int, str, str, str, list[tuple[float, str]]]]],
    dedup_ings: list[tuple[Any, ...]],
    dosage_form: str | None,
    med_name: str | None,
    *,
    sctid_key: tuple[int, ...] | None = None,
    abdm_cd_sctid_index: dict[tuple[int, ...], list[tuple[str, int, str, str, str, list[tuple[float, str]]]]] | None = None,
) -> tuple[str, int] | None:
    """Deterministically match a Tata 1mg medicine to an ABDM clinical_drug using Canonical Identity Rules."""
    if not dedup_ings:
        return None
    used_sctid_lookup = False
    if sctid_key and abdm_cd_sctid_index:
        used_sctid_lookup = True
        candidates = abdm_cd_sctid_index.get(sctid_key)
    else:
        base_key = tuple(sorted(_base_substance(item[2]) for item in dedup_ings))
        candidates = abdm_cd_index.get(base_key)
    if not candidates:
        return None

    onemg_strengths_by_ing: list[tuple[str, str, float, str]] = []
    for _ing_u, _ord, ing_name, _s_raw, s_val, s_unit, s_mg in dedup_ings:
        n_val, n_unit, calc_mg = _norm_unit(s_val, s_unit)
        use_mg = float(s_mg) if s_mg is not None else calc_mg
        ing_full = re.sub(r"\s+", " ", (ing_name or "").strip().lower())
        ing_k = _base_substance(ing_name)
        if use_mg is not None:
            onemg_strengths_by_ing.append((ing_full, ing_k, round(use_mg, 4), "mg"))
        elif n_val is not None and n_unit:
            onemg_strengths_by_ing.append((ing_full, ing_k, round(float(n_val), 4), n_unit))
    if len(onemg_strengths_by_ing) != len(dedup_ings):
        return None
    onemg_strengths = sorted((v, u) for _, _, v, u in onemg_strengths_by_ing)

    onemg_form = _form_family(dosage_form or med_name)
    onemg_rel = _release_tag(f"{dosage_form or ''} {med_name or ''}")
    if not onemg_form:
        return None

    matches: list[tuple[str, int]] = []
    seen_uids: set[str] = set()
    for abdm_uid, abdm_sctid, abdm_name, abdm_form, abdm_rel, abdm_strengths in candidates:
        if len(abdm_strengths) != len(onemg_strengths):
            continue
        if not abdm_form or onemg_form != abdm_form:
            continue
        if onemg_rel != abdm_rel:
            continue
        # When matching by name fallback (no SCTID), disallow silent salt-stripping mismatches
        if not used_sctid_lookup and abdm_name:
            abdm_low = abdm_name.lower()
            if not all(
                (ifull == ik) or (ifull in abdm_low)
                for ifull, ik, _ov, _ou in onemg_strengths_by_ing
                if ifull
            ):
                continue
        # For multi-ingredient drugs, verify each ingredient's own strength appears in abdm_name when available
        if len(onemg_strengths_by_ing) > 1 and abdm_name:
            abdm_low = abdm_name.lower()
            if not all(
                any(
                    abs(av - ov) <= max(0.01, ov * 0.01) and au == ou
                    for av, au in abdm_strengths
                )
                and (not ik or ik in abdm_low or sctid_key is not None)
                for _ifull, ik, ov, ou in onemg_strengths_by_ing
            ):
                continue
        if not all(
            au == ou and abs(av - ov) <= max(0.01, ov * 0.01)
            for (av, au), (ov, ou) in zip(abdm_strengths, onemg_strengths)
        ):
            continue
        if abdm_uid not in seen_uids:
            seen_uids.add(abdm_uid)
            matches.append((abdm_uid, abdm_sctid))
    if len(matches) == 1:
        return matches[0]
    return None


def _load_onemg(target_conn: psycopg.Connection, onemg_dsn: str, abdm_maps: dict[str, Any]) -> None:
    """Load Tata 1mg (pharma_db.gold v1, 537 medicines with strength_mg) into Gold v2."""
    logger.info("Loading Tata 1mg (v1 gold) from %s ...", _db_name_from_dsn(onemg_dsn))
    dose_form_by_name = dict(abdm_maps["dose_form_by_name"])
    party_by_slug = dict(abdm_maps["party_by_slug"])
    ing_by_slug = dict(abdm_maps["ingredient_by_slug"])
    abdm_cd_index = abdm_maps["abdm_cd_index"]
    fresh_until = datetime.now(timezone.utc) + timedelta(days=30)
    linked_abdm_count = 0

    with psycopg.connect(onemg_dsn) as src_conn, src_conn.cursor() as src, target_conn.cursor() as dst:
        # 1. Parties (manufacturers & marketers)
        src.execute("SELECT medicine_id, party_role, party_name, address, pincode FROM gold.medicine_parties")
        mfr_by_med: dict[str, str] = {}
        mkt_by_med: dict[str, str] = {}
        new_parties = []
        for med_id, role, name, addr, pin in src.fetchall():
            if not name or not name.strip():
                continue
            clean = name.strip()
            slug = _slug(clean, f"party-{_sha256_text(clean)[:10]}")
            if slug not in party_by_slug:
                uid = str(uuid.uuid5(_NS, f"onemg:party:{slug}"))
                party_by_slug[slug] = uid
                new_parties.append((uid, clean, slug, addr, pin, SOURCE_ONEMG_ID, BATCH_ONEMG_ID))
            if (role or "").lower() == "manufacturer":
                mfr_by_med[med_id] = party_by_slug[slug]
            else:
                mkt_by_med[med_id] = party_by_slug[slug]
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.parties (party_id, party_name, normalized_slug, address, pincode, source_id, batch_id)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (normalized_slug) DO NOTHING
            """,
            new_parties,
            "onemg.new_parties",
        )

        # 2. Ingredients
        src.execute(
            """
            SELECT medicine_id, ingredient_order, ingredient_name, ingredient_slug,
                   ingredient_strength_raw, strength_value, strength_unit, strength_mg
            FROM gold.medicine_ingredients
            ORDER BY medicine_id, ingredient_order
            """
        )
        ing_by_med: dict[str, list[tuple[Any, ...]]] = defaultdict(list)
        new_ings = []
        for med_id, ord_i, name, slug, s_raw, s_val, s_unit, s_mg in src.fetchall():
            clean = (name or "").strip()
            if not clean:
                continue
            use_slug = _slug(slug or clean, f"ing-{_sha256_text(clean)[:10]}")
            if use_slug not in ing_by_slug:
                uid = str(uuid.uuid5(_NS, f"onemg:ingredient:{use_slug}"))
                ing_by_slug[use_slug] = uid
                new_ings.append((uid, clean, use_slug, SOURCE_ONEMG_ID, BATCH_ONEMG_ID))
            ing_by_med[med_id].append((ing_by_slug[use_slug], ord_i, clean, s_raw, s_val, s_unit, s_mg))
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.ingredients (ingredient_id, ingredient_name, ingredient_slug, source_id, batch_id)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (ingredient_slug) DO NOTHING
            """,
            new_ings,
            "onemg.new_ingredients",
        )

        # 3. Medicines -> clinical_drugs, clinical_drug_ingredients, branded_drugs, presentations, source_offers
        src.execute(
            """
            SELECT medicine_id, medicine_name, generic_name, brand_name, dosage_form,
                   salt_composition, prescription_required, therapeutic_class,
                   pack_quantity, pack_unit, packaging_type, mrp, price_currency,
                   price_per_unit, availability_status, source_url, source_last_updated,
                   content_hash, additional_data, row_hash
            FROM gold.medicines
            ORDER BY medicine_id
            """
        )
        meds = src.fetchall()

        new_dfs = []
        cd_rows = []
        cdi_rows = []
        bd_rows = []
        pres_rows = []
        smr_rows = []
        cw_rows = []
        offer_rows = []

        cd_by_med: dict[str, str] = {}
        pres_by_med: dict[str, str] = {}

        abdm_cd_sctid_index = abdm_maps.get("abdm_cd_sctid_index", {})
        ing_sctid_by_name = abdm_maps.get("ing_sctid_by_name", {})
        abdm_ing_by_sctid = abdm_maps.get("ing_by_sctid", {})
        unmatched_ing_names = [
            item[2]
            for items in ing_by_med.values()
            for item in items
            if item[2] and _base_substance(item[2]) not in ing_sctid_by_name and item[2].strip().lower() not in ing_sctid_by_name
        ]
        snomed_alias_sctids = _resolve_snomed_substance_aliases(target_conn, unmatched_ing_names, abdm_ing_by_sctid)

        for (
            med_id, med_name, gen_name, brand_name, dosage_form, salt_comp, rx_req,
            t_class, pack_qty, pack_unit, pack_type, mrp, curr, ppu, avail,
            src_url, src_updated, c_hash, add_data, r_hash
        ) in meds:
            df_uid = None
            if dosage_form and dosage_form.strip():
                df_key = dosage_form.strip().lower()
                if df_key not in dose_form_by_name:
                    df_uid = str(uuid.uuid5(_NS, f"onemg:dose_form:{df_key}"))
                    dose_form_by_name[df_key] = df_uid
                    new_dfs.append((df_uid, dosage_form.strip(), SOURCE_ONEMG_ID, BATCH_ONEMG_ID))
                else:
                    df_uid = dose_form_by_name[df_key]

            med_ings = ing_by_med.get(med_id, [])
            dedup_ings = []
            seen_i: set[str] = set()
            for item in med_ings:
                if item[0] in seen_i:
                    continue
                seen_i.add(item[0])
                dedup_ings.append(item)

            sctid_list: list[int] = []
            for item in dedup_ings:
                iname_l = (item[2] or "").strip().lower()
                ibase = _base_substance(item[2])
                sc = snomed_alias_sctids.get(iname_l) or ing_sctid_by_name.get(iname_l) or ing_sctid_by_name.get(ibase)
                if sc is not None:
                    sctid_list.append(sc)
            sctid_key = tuple(sorted(sctid_list)) if len(sctid_list) == len(dedup_ings) and dedup_ings else None

            matched_abdm = _match_abdm_clinical_drug(
                abdm_cd_index,
                dedup_ings,
                dosage_form,
                med_name,
                sctid_key=sctid_key,
                abdm_cd_sctid_index=abdm_cd_sctid_index,
            )
            if matched_abdm is not None:
                cd_u = matched_abdm[0]
                linked_abdm_count += 1
                cw_conf = 0.9500
            else:
                cd_u = str(uuid.uuid5(_NS, f"onemg:clinical_drug:{med_id}"))
                cw_conf = 0.0000

            bd_u = str(uuid.uuid5(_NS, f"onemg:branded_drug:{med_id}"))
            p_u = str(uuid.uuid5(_NS, f"onemg:presentation:{med_id}"))
            smr_u = str(uuid.uuid5(_NS, f"smr:onemg:offer:{med_id}"))
            cw_u = str(uuid.uuid5(_NS, f"cw:onemg:pres:{med_id}"))
            off_u = str(uuid.uuid5(_NS, f"offer:onemg:{med_id}"))

            cd_by_med[med_id] = cd_u
            pres_by_med[med_id] = p_u

            if matched_abdm is None:
                cd_rows.append(
                    (cd_u, (gen_name or salt_comp or med_name or med_id).strip(), salt_comp, len(dedup_ings), df_uid, t_class, SOURCE_ONEMG_ID, BATCH_ONEMG_ID)
                )
                for idx, (ing_u, _ord, ing_name, s_raw, s_val, s_unit, s_mg) in enumerate(dedup_ings, start=1):
                    n_val, n_unit, calc_mg = _norm_unit(s_val, s_unit)
                    use_mg = float(s_mg) if s_mg is not None else calc_mg
                    cdi_rows.append(
                        (cd_u, ing_u, idx, ing_name, s_raw, s_val, s_unit, use_mg, n_val, n_unit, SOURCE_ONEMG_ID, BATCH_ONEMG_ID)
                    )

            bd_rows.append((bd_u, cd_u, mfr_by_med.get(med_id), (brand_name or med_name or med_id).strip(), SOURCE_ONEMG_ID, BATCH_ONEMG_ID))
            use_pack_qty = pack_qty if (pack_qty is not None and pack_unit) else None
            use_pack_unit = pack_unit if use_pack_qty is not None else None
            pres_rows.append(
                (p_u, cd_u, bd_u, mfr_by_med.get(med_id), mkt_by_med.get(med_id), (med_name or med_id).strip(), use_pack_qty, use_pack_unit, pack_type, rx_req, SOURCE_ONEMG_ID, BATCH_ONEMG_ID)
            )
            raw_h = r_hash or _sha256_row({"medicine_id": med_id, "name": med_name})
            cont_h = c_hash or _sha256_text(med_name or med_id)
            smr_rows.append((smr_u, None, SOURCE_ONEMG_ID, med_id, "offer", BATCH_ONEMG_ID, "v1_537", src_url, raw_h, src_updated, fresh_until))
            cw_rows.append((cw_u, smr_u, None, SOURCE_ONEMG_ID, "presentation", p_u, "deterministic_rule", cw_conf, "auto_approved", BATCH_ONEMG_ID, raw_h))
            offer_rows.append(
                (
                    off_u, smr_u, p_u, SOURCE_ONEMG_ID, BATCH_ONEMG_ID, med_id, (med_name or med_id).strip(),
                    salt_comp, src_url, mrp if (mrp is not None and mrp > 0) else None,
                    ppu if (ppu is not None and ppu > 0) else None, (curr or "INR"),
                    (avail or "unknown"), "commercial_licensed", fresh_until, "auto_verified",
                    src_updated, json.dumps(add_data or {}), cont_h, raw_h,
                )
            )

        _executemany_batched(
            dst,
            """
            INSERT INTO gold.dose_forms (dose_form_id, name, source_id, batch_id)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (dose_form_id) DO NOTHING
            """,
            new_dfs,
            "onemg.new_dose_forms",
        )
        logger.info("  [onemg.abdm_linked] %d / %d Tata 1mg medicines linked directly to ABDM clinical_drugs", linked_abdm_count, len(meds))
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.clinical_drugs (
                clinical_drug_id, canonical_name, salt_composition_display,
                ingredient_count, dose_form_id, therapeutic_role, source_id, batch_id
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (clinical_drug_id) DO NOTHING
            """,
            cd_rows,
            "onemg.clinical_drugs",
        )
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.clinical_drug_ingredients (
                clinical_drug_id, ingredient_id, ingredient_order, ingredient_name,
                strength_raw, strength_value, strength_unit, strength_mg,
                normalized_value, normalized_unit, source_id, batch_id
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (clinical_drug_id, ingredient_id) DO NOTHING
            """,
            cdi_rows,
            "onemg.clinical_drug_ingredients",
        )
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.branded_drugs (
                branded_drug_id, clinical_drug_id, supplier_id, brand_drug_name, source_id, batch_id
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (branded_drug_id) DO UPDATE SET
                clinical_drug_id = EXCLUDED.clinical_drug_id,
                supplier_id = EXCLUDED.supplier_id,
                brand_drug_name = EXCLUDED.brand_drug_name,
                batch_id = EXCLUDED.batch_id
            """,
            bd_rows,
            "onemg.branded_drugs",
        )
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.presentations (
                presentation_id, clinical_drug_id, branded_drug_id, manufacturer_id, marketer_id,
                presentation_name, pack_quantity, pack_unit, packaging_type, prescription_required,
                source_id, batch_id
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (presentation_id) DO UPDATE SET
                clinical_drug_id = EXCLUDED.clinical_drug_id,
                branded_drug_id = EXCLUDED.branded_drug_id,
                manufacturer_id = EXCLUDED.manufacturer_id,
                marketer_id = EXCLUDED.marketer_id,
                presentation_name = EXCLUDED.presentation_name,
                pack_quantity = EXCLUDED.pack_quantity,
                pack_unit = EXCLUDED.pack_unit,
                packaging_type = EXCLUDED.packaging_type,
                prescription_required = EXCLUDED.prescription_required,
                batch_id = EXCLUDED.batch_id
            """,
            pres_rows,
            "onemg.presentations",
        )
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.source_medicine_records (
                source_record_uuid, tenant_id, source_id, external_record_id,
                entity_scope, batch_id, source_version, raw_object_uri, raw_hash,
                source_updated_at, fresh_until
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (source_record_uuid) DO UPDATE SET
                batch_id = EXCLUDED.batch_id,
                source_version = EXCLUDED.source_version,
                raw_object_uri = EXCLUDED.raw_object_uri,
                raw_hash = EXCLUDED.raw_hash,
                source_updated_at = EXCLUDED.source_updated_at,
                fresh_until = EXCLUDED.fresh_until
            """,
            smr_rows,
            "onemg.source_medicine_records",
        )
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.canonical_crosswalk (
                crosswalk_id, source_record_uuid, tenant_id, source_id,
                entity_type, presentation_id, match_method, confidence_score,
                verification_status, batch_id, row_hash
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (crosswalk_id) DO UPDATE SET
                presentation_id = EXCLUDED.presentation_id,
                match_method = EXCLUDED.match_method,
                confidence_score = EXCLUDED.confidence_score,
                verification_status = EXCLUDED.verification_status,
                batch_id = EXCLUDED.batch_id,
                row_hash = EXCLUDED.row_hash
            """,
            cw_rows,
            "onemg.canonical_crosswalk",
        )
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.source_offers (
                offer_id, source_record_uuid, presentation_id, source_id, batch_id,
                legacy_medicine_id, source_title, raw_salt_text, source_url, mrp,
                price_per_unit, price_currency, availability_status, data_classification,
                fresh_until, verification_status, source_updated_at, additional_data,
                content_hash, row_hash
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s)
            ON CONFLICT (source_record_uuid) DO UPDATE SET
                batch_id = EXCLUDED.batch_id,
                source_title = EXCLUDED.source_title,
                raw_salt_text = EXCLUDED.raw_salt_text,
                source_url = EXCLUDED.source_url,
                mrp = EXCLUDED.mrp,
                price_per_unit = EXCLUDED.price_per_unit,
                availability_status = EXCLUDED.availability_status,
                fresh_until = EXCLUDED.fresh_until,
                verification_status = EXCLUDED.verification_status,
                source_updated_at = EXCLUDED.source_updated_at,
                additional_data = EXCLUDED.additional_data,
                content_hash = EXCLUDED.content_hash,
                row_hash = EXCLUDED.row_hash
            """,
            offer_rows,
            "onemg.source_offers",
        )
        target_conn.commit()

        # 4. Presentation images
        src.execute("SELECT medicine_id, image_url, image_s3_key, image_storage_url, local_image_path, is_primary, image_order FROM gold.medicine_images")
        img_rows = []
        for med_id, url, s3k, surl, lpath, is_p, ord_i in src.fetchall():
            p_u = pres_by_med.get(med_id)
            if p_u and url:
                img_rows.append((p_u, url, s3k, surl, lpath, bool(is_p), max(1, int(ord_i or 1)), SOURCE_ONEMG_ID, BATCH_ONEMG_ID))
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.presentation_images (
                presentation_id, image_url, image_s3_key, image_storage_url, local_image_path,
                is_primary, image_order, source_id, batch_id
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (presentation_id, source_id, image_url) DO UPDATE SET
                image_s3_key = COALESCE(EXCLUDED.image_s3_key, gold.presentation_images.image_s3_key),
                image_storage_url = COALESCE(EXCLUDED.image_storage_url, gold.presentation_images.image_storage_url),
                local_image_path = COALESCE(EXCLUDED.local_image_path, gold.presentation_images.local_image_path),
                is_primary = EXCLUDED.is_primary,
                image_order = EXCLUDED.image_order
            """,
            img_rows,
            "onemg.presentation_images",
        )

        # 5. Clinical-drug knowledge & safety (combo-safe: NEVER pushed onto single ingredients!)
        src.execute("SELECT medicine_id, use_order, use_text, row_hash FROM gold.medicine_uses")
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.clinical_drug_uses (clinical_drug_id, source_id, batch_id, use_order, use_text, content_hash, row_hash)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (clinical_drug_id, source_id, content_hash) DO NOTHING
            """,
            [(cd_by_med[m], SOURCE_ONEMG_ID, BATCH_ONEMG_ID, max(1, int(o or 1)), t, _sha256_text(t.strip().lower()), rh or _sha256_text(t)) for m, o, t, rh in src.fetchall() if m in cd_by_med and t],
            "onemg.clinical_drug_uses",
        )

        src.execute("SELECT medicine_id, warning_order, warning_text, row_hash FROM gold.medicine_warnings")
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.clinical_drug_warnings (clinical_drug_id, source_id, batch_id, warning_order, warning_text, content_hash, row_hash)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (clinical_drug_id, source_id, content_hash) DO NOTHING
            """,
            [(cd_by_med[m], SOURCE_ONEMG_ID, BATCH_ONEMG_ID, max(1, int(o or 1)), t, _sha256_text(t.strip().lower()), rh or _sha256_text(t)) for m, o, t, rh in src.fetchall() if m in cd_by_med and t],
            "onemg.clinical_drug_warnings",
        )

        src.execute("SELECT medicine_id, side_effect_order, side_effect_text, row_hash FROM gold.medicine_side_effects")
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.clinical_drug_side_effects (clinical_drug_id, source_id, batch_id, side_effect_order, side_effect_text, content_hash, row_hash)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (clinical_drug_id, source_id, content_hash) DO NOTHING
            """,
            [(cd_by_med[m], SOURCE_ONEMG_ID, BATCH_ONEMG_ID, max(1, int(o or 1)), t, _sha256_text(t.strip().lower()), rh or _sha256_text(t)) for m, o, t, rh in src.fetchall() if m in cd_by_med and t],
            "onemg.clinical_drug_side_effects",
        )

        src.execute("SELECT medicine_id, factor, severity, effect, advice, row_hash FROM gold.medicine_food_interactions")
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.clinical_drug_food_interactions (clinical_drug_id, source_id, batch_id, factor, severity, effect, advice, content_hash, row_hash)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (clinical_drug_id, source_id, content_hash) DO NOTHING
            """,
            [(cd_by_med[m], SOURCE_ONEMG_ID, BATCH_ONEMG_ID, f, sev, eff, adv, _sha256_text(f"{f}|{sev}|{eff}|{adv}".lower()), rh or _sha256_text(str(f))) for m, f, sev, eff, adv, rh in src.fetchall() if m in cd_by_med and f],
            "onemg.clinical_drug_food_interactions",
        )

        src.execute("SELECT medicine_id, interaction_order, drug, severity, route, effect, advice, row_hash FROM gold.medicine_drug_interactions")
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.clinical_drug_interactions (clinical_drug_id, source_id, batch_id, interaction_order, interacting_drug_name, severity, route, effect, advice, content_hash, row_hash)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (clinical_drug_id, source_id, content_hash) DO NOTHING
            """,
            [(cd_by_med[m], SOURCE_ONEMG_ID, BATCH_ONEMG_ID, max(1, int(o or 1)), d, sev, rt, eff, adv, _sha256_text(f"{d}|{sev}|{eff}|{adv}".lower()), rh or _sha256_text(str(d))) for m, o, d, sev, rt, eff, adv, rh in src.fetchall() if m in cd_by_med and d],
            "onemg.clinical_drug_interactions",
        )

        src.execute("SELECT medicine_id, interaction_type, status, description, additional_data, row_hash FROM gold.medicine_safety_interactions")
        safety_rows = []
        seen_current: set[tuple[str, str]] = set()
        for m, itype, st, desc, add_d, rh in src.fetchall():
            if m not in cd_by_med or not itype:
                continue
            cd_u = cd_by_med[m]
            key = (cd_u, itype.strip().lower())
            is_curr = key not in seen_current
            seen_current.add(key)
            ch = _sha256_text(f"{itype}|{st}|{desc}".lower())
            safety_rows.append((cd_u, SOURCE_ONEMG_ID, BATCH_ONEMG_ID, itype.strip().lower(), st, desc, is_curr, json.dumps(add_d or {}), ch, rh or ch))
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.clinical_drug_safety_advice (
                clinical_drug_id, source_id, batch_id, interaction_type, status, description,
                is_current, additional_data, content_hash, row_hash
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s)
            ON CONFLICT (clinical_drug_id, source_id, interaction_type, content_hash) DO NOTHING
            """,
            safety_rows,
            "onemg.clinical_drug_safety_advice",
        )
        target_conn.commit()


def _table_exists(conn: psycopg.Connection, schema_name: str, table_name: str) -> bool:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT EXISTS (
                SELECT 1 FROM information_schema.tables
                WHERE table_schema = %s AND table_name = %s
            )
            """,
            (schema_name, table_name),
        )
        return bool(cur.fetchone()[0])


def _load_abdm_from_silver(target_conn: psycopg.Connection, silver_abdm_schema: str = "silver_abdm") -> dict[str, Any]:
    """Load normalized `silver_abdm.*` tables into Gold v2 and return lookup maps for Tata 1mg alignment."""
    maps: dict[str, Any] = {
        "dose_form_by_name": {},
        "party_by_slug": {},
        "ingredient_by_slug": {},
        "abdm_cd_index": defaultdict(list),
        "abdm_cd_sctid_index": defaultdict(list),
        "ing_sctid_by_name": {},
        "ing_by_sctid": {},
        "cd_by_sctid": {},
    }
    if not _table_exists(target_conn, silver_abdm_schema, "abdm_clinical_drugs"):
        logger.warning("Schema %s.abdm_clinical_drugs not found; skipping ABDM Silver -> Gold v2 load.", silver_abdm_schema)
        return maps

    df_by_sctid: dict[int, str] = {}
    df_name_by_sctid: dict[int, str] = {}
    rt_by_sctid: dict[int, str] = {}
    bf_by_sctid: dict[int, str] = {}
    party_by_sctid: dict[int, str] = {}
    ing_by_sctid: dict[int, str] = {}
    ing_name_by_sctid: dict[int, str] = {}
    cd_by_sctid: dict[int, str] = {}
    bd_by_sctid: dict[int, str] = {}
    gs_by_generic: dict[int, list[tuple[int, str]]] = defaultdict(list)

    s_id = sql.Identifier(silver_abdm_schema)
    with target_conn.cursor() as src, target_conn.cursor() as dst:
        if _table_exists(target_conn, silver_abdm_schema, "abdm_dose_forms"):
            src.execute(sql.SQL("SELECT sctid, name FROM {s}.abdm_dose_forms").format(s=s_id))
            df_rows = []
            for sctid, name in src.fetchall():
                sc = int(sctid)
                uid = str(uuid.uuid5(_NS, f"abdm:dose_form:{sc}"))
                clean_name = (name or f"Dose Form {sc}").strip()
                df_by_sctid[sc] = uid
                df_name_by_sctid[sc] = clean_name
                maps["dose_form_by_name"].setdefault(clean_name.lower(), uid)
                df_rows.append((uid, sc, clean_name, "India Edition", "snapshot", True, SOURCE_ABDM_ID, BATCH_ABDM_ID))
            _executemany_batched(
                dst,
                """
                INSERT INTO gold.dose_forms (dose_form_id, snomed_sctid, name, snomed_edition, snomed_release_version, snomed_is_active, source_id, batch_id)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (snomed_sctid) DO NOTHING
                """,
                df_rows,
                "silver_abdm.dose_forms",
            )

        if _table_exists(target_conn, silver_abdm_schema, "abdm_routes"):
            src.execute(sql.SQL("SELECT sctid, name FROM {s}.abdm_routes").format(s=s_id))
            rt_rows = []
            for sctid, name in src.fetchall():
                sc = int(sctid)
                uid = str(uuid.uuid5(_NS, f"abdm:route:{sc}"))
                rt_by_sctid[sc] = uid
                rt_rows.append((uid, sc, (name or f"Route {sc}").strip(), "India Edition", "snapshot", True, SOURCE_ABDM_ID, BATCH_ABDM_ID))
            _executemany_batched(
                dst,
                """
                INSERT INTO gold.routes_of_administration (route_id, snomed_sctid, name, snomed_edition, snomed_release_version, snomed_is_active, source_id, batch_id)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (snomed_sctid) DO NOTHING
                """,
                rt_rows,
                "silver_abdm.routes",
            )

        if _table_exists(target_conn, silver_abdm_schema, "abdm_brand_families"):
            src.execute(sql.SQL("SELECT abdm_product_sctid, family_name FROM {s}.abdm_brand_families").format(s=s_id))
            bf_rows = []
            for sctid, name in src.fetchall():
                sc = int(sctid)
                uid = str(uuid.uuid5(_NS, f"abdm:product:{sc}"))
                bf_by_sctid[sc] = uid
                bf_rows.append((uid, sc, (name or f"Product {sc}").strip(), SOURCE_ABDM_ID, BATCH_ABDM_ID))
            _executemany_batched(
                dst,
                """
                INSERT INTO gold.brand_families (brand_family_id, abdm_product_sctid, family_name, source_id, batch_id)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (abdm_product_sctid) DO NOTHING
                """,
                bf_rows,
                "silver_abdm.brand_families",
            )

        if _table_exists(target_conn, silver_abdm_schema, "abdm_suppliers"):
            src.execute(sql.SQL("SELECT abdm_supplier_sctid, party_name, normalized_slug, country FROM {s}.abdm_suppliers").format(s=s_id))
            party_rows = []
            for sctid, name, slug_val, country in src.fetchall():
                sc = int(sctid)
                uid = str(uuid.uuid5(_NS, f"abdm:supplier:{sc}"))
                clean_name = (name or f"Supplier {sc}").strip()
                slug = slug_val or _slug(clean_name, f"supplier-{sc}")
                party_by_sctid[sc] = uid
                maps["party_by_slug"].setdefault(slug, uid)
                party_rows.append((uid, sc, clean_name, slug, country, SOURCE_ABDM_ID, BATCH_ABDM_ID))
            _executemany_batched(
                dst,
                """
                INSERT INTO gold.parties (party_id, abdm_supplier_sctid, party_name, normalized_slug, country, source_id, batch_id)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (abdm_supplier_sctid) DO NOTHING
                """,
                party_rows,
                "silver_abdm.parties",
            )

        if _table_exists(target_conn, silver_abdm_schema, "abdm_substances"):
            src.execute(
                sql.SQL(
                    "SELECT snomed_sctid, ingredient_name, ingredient_slug, cas_number, unii, description, "
                    "molecular_weight, toxicity, smiles, inchi, iupac_name, molecular_formula "
                    "FROM {s}.abdm_substances"
                ).format(s=s_id)
            )
            ing_rows = []
            for sctid, name, slug_val, cas, unii, desc, mw, tox, smiles, inchi, iupac, mf in src.fetchall():
                sc = int(sctid)
                uid = str(uuid.uuid5(_NS, f"abdm:substance:{sc}"))
                clean_name = (name or f"Substance {sc}").strip()
                slug = slug_val or _slug(clean_name, f"substance-{sc}")
                ing_by_sctid[sc] = uid
                ing_name_by_sctid[sc] = clean_name
                maps["ing_by_sctid"][sc] = uid
                maps["ing_sctid_by_name"][clean_name.lower()] = sc
                base_n = _base_substance(clean_name)
                if base_n:
                    maps["ing_sctid_by_name"].setdefault(base_n, sc)
                maps["ingredient_by_slug"].setdefault(slug, uid)
                ing_rows.append((uid, sc, clean_name, slug, "India Edition", "snapshot", True, cas, unii, mf, mw, smiles, inchi, iupac, desc, tox, SOURCE_ABDM_ID, BATCH_ABDM_ID))
            _executemany_batched(
                dst,
                """
                INSERT INTO gold.ingredients (
                    ingredient_id, snomed_sctid, ingredient_name, ingredient_slug,
                    snomed_edition, snomed_release_version, snomed_is_active,
                    cas_number, unii, molecular_formula, molecular_weight,
                    smiles, inchi, iupac_name, description, toxicity, source_id, batch_id
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (snomed_sctid) DO NOTHING
                """,
                ing_rows,
                "silver_abdm.ingredients",
            )

        if _table_exists(target_conn, silver_abdm_schema, "abdm_clinical_drug_ingredients"):
            src.execute(
                sql.SQL(
                    "SELECT abdm_generic_sctid, substance_sctid, ingredient_order, ingredient_name, "
                    "strength_raw, strength_value, strength_unit, strength_mg, denominator_value, denominator_unit "
                    "FROM {s}.abdm_clinical_drug_ingredients ORDER BY abdm_generic_sctid, ingredient_order"
                ).format(s=s_id)
            )
            for gsctid, sub_sctid, _ord_i, iname, s_raw, s_val, s_unit, s_mg, d_val, d_unit in src.fetchall():
                gs_by_generic[int(gsctid)].append((
                    int(sub_sctid),
                    iname or ing_name_by_sctid.get(int(sub_sctid), f"Substance {sub_sctid}"),
                    s_raw, s_val, s_unit, s_mg, d_val, d_unit,
                ))

        src.execute(
            sql.SQL(
                "SELECT abdm_generic_sctid, canonical_name, dose_form_sctid, salt_composition_display, "
                "ingredient_count, therapeutic_role, indication, contraindication, abdm_classification, regulatory_source "
                "FROM {s}.abdm_clinical_drugs"
            ).format(s=s_id)
        )
        cd_rows = []
        smr_rows = []
        cw_rows = []
        parsed_cd_strengths: dict[int, list[dict[str, Any]]] = {}
        for gsctid, cname, df_sctid, salt_disp, ing_cnt, trole, ind, contra, cls_txt, reg_src in src.fetchall():
            gs = int(gsctid)
            uid = str(uuid.uuid5(_NS, f"abdm:generic:{gs}"))
            cd_by_sctid[gs] = uid
            maps["cd_by_sctid"][gs] = uid
            clean_name = (cname or f"Generic {gs}").strip()
            df_uuid = df_by_sctid.get(int(df_sctid)) if df_sctid else None
            df_name = df_name_by_sctid.get(int(df_sctid), "") if df_sctid else ""
            sub_items = gs_by_generic.get(gs, [])
            inames = [item[1] for item in sub_items]
            fallback_strengths = parse_abdm_multi_ingredient_strengths(clean_name, inames) if sub_items else []
            parsed_cd_strengths[gs] = fallback_strengths
            cd_entry = (
                uid,
                gs,
                clean_name,
                _form_family(df_name or clean_name),
                _release_tag(f"{df_name} {clean_name}"),
                _extract_abdm_strengths(clean_name),
            )
            base_key = tuple(sorted(_base_substance(iname) for iname in inames if _base_substance(iname)))
            if base_key:
                maps["abdm_cd_index"][base_key].append(cd_entry)
            sctid_key = tuple(sorted(item[0] for item in sub_items))
            if sctid_key:
                maps["abdm_cd_sctid_index"][sctid_key].append(cd_entry)

            resolved_salt = (salt_disp or "").strip() or None
            if not resolved_salt and sub_items:
                parts = []
                for idx_i, item in enumerate(sub_items):
                    sr = item[2] or (fallback_strengths[idx_i].get("strength_raw") if idx_i < len(fallback_strengths) else None)
                    parts.append(f"{item[1]} ({sr})" if sr else item[1])
                resolved_salt = " + ".join(parts) or None

            raw_hash = _sha256_row({"id": gs, "name": clean_name, "dose_form_id": df_sctid})
            cd_rows.append(
                (
                    uid, gs, clean_name, resolved_salt, "India Edition", "snapshot", True,
                    int(ing_cnt or len(sub_items)), df_uuid, trole, ind, contra, cls_txt, reg_src,
                    SOURCE_ABDM_ID, BATCH_ABDM_ID,
                )
            )
            smr_uuid = str(uuid.uuid5(_NS, f"smr:abdm:clinical_drug:{gs}"))
            smr_rows.append((smr_uuid, None, SOURCE_ABDM_ID, str(gs), "clinical_drug", BATCH_ABDM_ID, "snapshot", raw_hash))
            cw_uuid = str(uuid.uuid5(_NS, f"cw:abdm:clinical_drug:{gs}"))
            cw_rows.append((cw_uuid, smr_uuid, None, SOURCE_ABDM_ID, "clinical_drug", uid, "built_in_sctid", 1.0, "auto_approved", BATCH_ABDM_ID, raw_hash))

        _executemany_batched(
            dst,
            """
            INSERT INTO gold.clinical_drugs (
                clinical_drug_id, abdm_generic_sctid, canonical_name, salt_composition_display,
                snomed_edition, snomed_release_version, snomed_is_active,
                ingredient_count, dose_form_id, therapeutic_role, indication,
                contraindication, abdm_classification, regulatory_source,
                source_id, batch_id
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (abdm_generic_sctid) DO UPDATE SET
                canonical_name = EXCLUDED.canonical_name,
                salt_composition_display = COALESCE(EXCLUDED.salt_composition_display, gold.clinical_drugs.salt_composition_display),
                ingredient_count = EXCLUDED.ingredient_count,
                dose_form_id = EXCLUDED.dose_form_id,
                therapeutic_role = EXCLUDED.therapeutic_role,
                indication = EXCLUDED.indication,
                contraindication = EXCLUDED.contraindication,
                abdm_classification = EXCLUDED.abdm_classification,
                regulatory_source = EXCLUDED.regulatory_source,
                batch_id = EXCLUDED.batch_id
            """,
            cd_rows,
            "silver_abdm.clinical_drugs",
        )
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.source_medicine_records (
                source_record_uuid, tenant_id, source_id, external_record_id,
                entity_scope, batch_id, source_version, raw_hash
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (source_record_uuid) DO NOTHING
            """,
            smr_rows,
            "silver_abdm.source_medicine_records",
        )
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.canonical_crosswalk (
                crosswalk_id, source_record_uuid, tenant_id, source_id,
                entity_type, clinical_drug_id, match_method, confidence_score,
                verification_status, batch_id, row_hash
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (crosswalk_id) DO NOTHING
            """,
            cw_rows,
            "silver_abdm.canonical_crosswalk",
        )

        if _table_exists(target_conn, silver_abdm_schema, "abdm_clinical_drug_routes"):
            src.execute(sql.SQL("SELECT abdm_generic_sctid, route_sctid FROM {s}.abdm_clinical_drug_routes").format(s=s_id))
            cdr_rows = [
                (cd_by_sctid[int(gs)], rt_by_sctid[int(rs)], SOURCE_ABDM_ID, BATCH_ABDM_ID)
                for gs, rs in src.fetchall()
                if int(gs) in cd_by_sctid and int(rs) in rt_by_sctid
            ]
            if cd_by_sctid:
                with target_conn.cursor() as cur_cd_tmp:
                    cur_cd_tmp.execute(
                        "CREATE TEMP TABLE IF NOT EXISTS _tmp_abdm_cd_sil (clinical_drug_id uuid PRIMARY KEY) ON COMMIT DROP"
                    )
                    cur_cd_tmp.execute("TRUNCATE _tmp_abdm_cd_sil")
                    _executemany_batched(
                        cur_cd_tmp,
                        "INSERT INTO _tmp_abdm_cd_sil (clinical_drug_id) VALUES (%s) ON CONFLICT DO NOTHING",
                        [(cid,) for cid in cd_by_sctid.values()],
                        "silver_abdm.tmp_cd_all",
                    )
            if cdr_rows:
                with target_conn.cursor() as cur_rt_tmp:
                    cur_rt_tmp.execute(
                        "CREATE TEMP TABLE IF NOT EXISTS _tmp_abdm_cdr_sil (clinical_drug_id uuid, route_id uuid) ON COMMIT DROP"
                    )
                    cur_rt_tmp.execute("TRUNCATE _tmp_abdm_cdr_sil")
                    _executemany_batched(
                        cur_rt_tmp,
                        "INSERT INTO _tmp_abdm_cdr_sil (clinical_drug_id, route_id) VALUES (%s, %s)",
                        [(r[0], r[1]) for r in cdr_rows],
                        "silver_abdm.tmp_cdr",
                    )
            _executemany_batched(
                dst,
                "INSERT INTO gold.clinical_drug_routes (clinical_drug_id, route_id, source_id, batch_id) VALUES (%s, %s, %s, %s) ON CONFLICT (clinical_drug_id, route_id) DO NOTHING",
                cdr_rows,
                "silver_abdm.clinical_drug_routes",
            )
            if cd_by_sctid:
                dst.execute(
                    """
                    DELETE FROM gold.clinical_drug_routes cdr
                    WHERE cdr.source_id = %s
                      AND EXISTS (SELECT 1 FROM _tmp_abdm_cd_sil c WHERE c.clinical_drug_id = cdr.clinical_drug_id)
                      AND NOT EXISTS (
                          SELECT 1 FROM _tmp_abdm_cdr_sil t
                          WHERE t.clinical_drug_id = cdr.clinical_drug_id AND t.route_id = cdr.route_id
                      )
                    """,
                    (SOURCE_ABDM_ID,),
                ) if cdr_rows else dst.execute(
                    """
                    DELETE FROM gold.clinical_drug_routes cdr
                    WHERE cdr.source_id = %s
                      AND EXISTS (SELECT 1 FROM _tmp_abdm_cd_sil c WHERE c.clinical_drug_id = cdr.clinical_drug_id)
                    """,
                    (SOURCE_ABDM_ID,),
                )

        cdi_rows = []
        for gs, pairs in gs_by_generic.items():
            cd_u = cd_by_sctid.get(gs)
            if not cd_u:
                continue
            fb_list = parsed_cd_strengths.get(gs, [])
            for order_i, item in enumerate(pairs, 1):
                ss, iname, s_raw, s_val, s_unit, s_mg, d_val, d_unit = item
                fb = fb_list[order_i - 1] if (order_i - 1) < len(fb_list) else {}
                use_raw = s_raw or fb.get("strength_raw")
                use_val = s_val if s_val is not None else fb.get("strength_value")
                use_unit = s_unit or fb.get("strength_unit")
                use_mg = s_mg if s_mg is not None else fb.get("strength_mg")
                use_d_val = d_val if d_val is not None else fb.get("denominator_value")
                use_d_unit = d_unit or fb.get("denominator_unit")
                n_val, n_unit, calc_mg = _norm_unit(use_val, use_unit)
                final_mg = float(use_mg) if use_mg is not None else calc_mg
                if ss in ing_by_sctid:
                    cdi_rows.append((
                        cd_u, ing_by_sctid[ss], order_i, iname,
                        use_raw, use_val, use_unit, final_mg, n_val, n_unit, use_d_val, use_d_unit,
                        SOURCE_ABDM_ID, BATCH_ABDM_ID,
                    ))
        if cdi_rows:
            with target_conn.cursor() as cur_ing_tmp:
                cur_ing_tmp.execute(
                    "CREATE TEMP TABLE IF NOT EXISTS _tmp_abdm_cdi_sil (clinical_drug_id uuid, ingredient_id uuid) ON COMMIT DROP"
                )
                cur_ing_tmp.execute("TRUNCATE _tmp_abdm_cdi_sil")
                _executemany_batched(
                    cur_ing_tmp,
                    "INSERT INTO _tmp_abdm_cdi_sil (clinical_drug_id, ingredient_id) VALUES (%s, %s)",
                    [(r[0], r[1]) for r in cdi_rows],
                    "silver_abdm.tmp_cdi",
                )
        _executemany_batched(
            dst,
            """
            INSERT INTO gold.clinical_drug_ingredients (
                clinical_drug_id, ingredient_id, ingredient_order, ingredient_name,
                strength_raw, strength_value, strength_unit, strength_mg,
                normalized_value, normalized_unit, denominator_value, denominator_unit,
                source_id, batch_id
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (clinical_drug_id, ingredient_id) DO UPDATE SET
                ingredient_order = EXCLUDED.ingredient_order,
                ingredient_name = EXCLUDED.ingredient_name,
                strength_raw = COALESCE(EXCLUDED.strength_raw, gold.clinical_drug_ingredients.strength_raw),
                strength_value = COALESCE(EXCLUDED.strength_value, gold.clinical_drug_ingredients.strength_value),
                strength_unit = COALESCE(EXCLUDED.strength_unit, gold.clinical_drug_ingredients.strength_unit),
                strength_mg = COALESCE(EXCLUDED.strength_mg, gold.clinical_drug_ingredients.strength_mg),
                normalized_value = COALESCE(EXCLUDED.normalized_value, gold.clinical_drug_ingredients.normalized_value),
                normalized_unit = COALESCE(EXCLUDED.normalized_unit, gold.clinical_drug_ingredients.normalized_unit),
                denominator_value = COALESCE(EXCLUDED.denominator_value, gold.clinical_drug_ingredients.denominator_value),
                denominator_unit = COALESCE(EXCLUDED.denominator_unit, gold.clinical_drug_ingredients.denominator_unit),
                batch_id = EXCLUDED.batch_id
            """,
            cdi_rows,
            "silver_abdm.clinical_drug_ingredients",
        )
        if cd_by_sctid:
            dst.execute(
                """
                DELETE FROM gold.clinical_drug_ingredients cdi
                WHERE cdi.source_id = %s
                  AND EXISTS (SELECT 1 FROM _tmp_abdm_cd_sil c WHERE c.clinical_drug_id = cdi.clinical_drug_id)
                  AND NOT EXISTS (
                      SELECT 1 FROM _tmp_abdm_cdi_sil t
                      WHERE t.clinical_drug_id = cdi.clinical_drug_id AND t.ingredient_id = cdi.ingredient_id
                  )
                """,
                (SOURCE_ABDM_ID,),
            ) if cdi_rows else dst.execute(
                """
                DELETE FROM gold.clinical_drug_ingredients cdi
                WHERE cdi.source_id = %s
                  AND EXISTS (SELECT 1 FROM _tmp_abdm_cd_sil c WHERE c.clinical_drug_id = cdi.clinical_drug_id)
                """,
                (SOURCE_ABDM_ID,),
            )

        if _table_exists(target_conn, silver_abdm_schema, "abdm_branded_drugs"):
            src.execute(
                sql.SQL(
                    "SELECT abdm_brand_sctid, brand_drug_name, abdm_product_sctid, abdm_supplier_sctid, "
                    "abdm_generic_sctid, license_number, license_status, excipient "
                    "FROM {s}.abdm_branded_drugs"
                ).format(s=s_id)
            )
            bd_rows = []
            pres_rows = []
            for bsctid, bname, prod_s, sup_s, gen_s, lic_no, lic_st, excip in src.fetchall():
                bs = int(bsctid)
                gs = int(gen_s) if gen_s is not None else None
                cd_u = cd_by_sctid.get(gs) if gs is not None else None
                bf_u = bf_by_sctid.get(int(prod_s)) if prod_s else None
                sup_u = party_by_sctid.get(int(sup_s)) if sup_s else None
                bd_u = str(uuid.uuid5(_NS, f"abdm:brand:{bs}"))
                bd_by_sctid[bs] = bd_u
                clean_name = (bname or f"Brand {bs}").strip()
                bd_rows.append((bd_u, bs, cd_u, bf_u, sup_u, clean_name, lic_no, lic_st, excip, SOURCE_ABDM_ID, BATCH_ABDM_ID))
                if cd_u is not None:
                    p_u = str(uuid.uuid5(_NS, f"abdm:presentation:{bs}"))
                    pres_rows.append((p_u, cd_u, bd_u, sup_u, clean_name, SOURCE_ABDM_ID, BATCH_ABDM_ID))
            _executemany_batched(
                dst,
                """
                INSERT INTO gold.branded_drugs (
                    branded_drug_id, abdm_brand_sctid, clinical_drug_id, brand_family_id,
                    supplier_id, brand_drug_name, license_number, license_status, excipient,
                    source_id, batch_id
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (abdm_brand_sctid) DO NOTHING
                """,
                bd_rows,
                "silver_abdm.branded_drugs",
            )
            _executemany_batched(
                dst,
                """
                INSERT INTO gold.presentations (
                    presentation_id, clinical_drug_id, branded_drug_id, manufacturer_id,
                    presentation_name, source_id, batch_id
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (presentation_id) DO NOTHING
                """,
                pres_rows,
                "silver_abdm.presentations",
            )
        target_conn.commit()

    return maps


def _load_hospital_from_silver(
    target_conn: psycopg.Connection,
    abdm_maps: dict[str, Any],
    silver_hospital_schema: str = "silver_hospital",
) -> int:
    """Load tenant-isolated `silver_hospital.*` formulary/pricing/aliases into Gold v2."""
    if not _table_exists(target_conn, silver_hospital_schema, "hospital_formulary_items"):
        logger.info("Schema %s.hospital_formulary_items not found; skipping Hospital Silver -> Gold v2.", silver_hospital_schema)
        return 0

    s_id = sql.Identifier(silver_hospital_schema)
    loaded = 0
    seen_codes_by_tenant: dict[str, set[str]] = {}
    with target_conn.cursor() as src, target_conn.cursor() as dst:
        src.execute(sql.SQL("SELECT tenant_id, tenant_code, tenant_name FROM {s}.hospital_tenants").format(s=s_id))
        tenants = src.fetchall()
        for tid, tcode, tname in tenants:
            tid_s = str(tid)
            seen_codes_by_tenant.setdefault(tid_s, set())
            src_uid = str(uuid.uuid5(_NS, f"source:hospital:{tcode}"))
            batch_uid = str(uuid.uuid5(_NS, f"batch:hospital:{tcode}:silver"))
            dst.execute(
                """
                INSERT INTO gold.tenants (tenant_id, tenant_code, tenant_name)
                VALUES (%s, %s, %s)
                ON CONFLICT (tenant_id) DO UPDATE SET tenant_name = EXCLUDED.tenant_name
                """,
                (tid_s, tcode, tname),
            )
            dst.execute(
                """
                INSERT INTO gold.sources (source_id, source_code, source_name, source_type, owner_tenant_id, visibility_scope, trust_priority, is_active)
                VALUES (%s, %s, %s, 'hospital_local', %s, 'tenant_private', 5, TRUE)
                ON CONFLICT (source_id) DO NOTHING
                """,
                (src_uid, f"hospital_{tcode.replace('-', '_')}", f"{tname} Formulary", tid_s),
            )
            dst.execute(
                """
                INSERT INTO gold.tenant_source_entitlements (tenant_id, source_id, is_allowed, allowed_classifications)
                VALUES (%s, %s, TRUE, ARRAY['public_catalog', 'commercial_licensed', 'restricted'])
                ON CONFLICT (tenant_id, source_id) DO NOTHING
                """,
                (tid_s, src_uid),
            )
            dst.execute(
                """
                INSERT INTO gold.ingestion_batches (batch_id, source_id, tenant_id, source_version, pipeline_run_id)
                VALUES (%s, %s, %s, 'silver_hospital', 'build_tables_v2_hospital')
                ON CONFLICT (batch_id) DO NOTHING
                """,
                (batch_uid, src_uid, tid_s),
            )

        src.execute(
            sql.SQL(
                "SELECT hf.tenant_id, ht.tenant_code, hf.local_drug_code, hf.local_name, hf.generic_name, "
                "hf.formulary_status, hf.is_active, hf.abdm_generic_sctid, hf.tata_1mg_id, "
                "hf.mrp, hf.contract_price, hf.stock_qty, hf.aliases, hf.raw_hash, hf.row_hash "
                "FROM {s}.hospital_formulary_items hf "
                "JOIN {s}.hospital_tenants ht ON ht.tenant_id = hf.tenant_id"
            ).format(s=s_id)
        )
        for (
            tid, tcode, local_code, local_name, gen_name, f_status, is_act,
            abdm_gs, onemg_id, mrp, c_price, stock_qty, aliases_json, raw_hash, row_hash
        ) in src.fetchall():
            tid_s = str(tid)
            seen_codes_by_tenant.setdefault(tid_s, set()).add(local_code)
            src_uid = str(uuid.uuid5(_NS, f"source:hospital:{tcode}"))
            batch_uid = str(uuid.uuid5(_NS, f"batch:hospital:{tcode}:silver"))

            pres_id = None
            bd_id = None
            cd_id = None
            if onemg_id:
                dst.execute(
                    """
                    SELECT p.presentation_id, p.branded_drug_id, p.clinical_drug_id
                    FROM gold.source_offers so
                    JOIN gold.presentations p ON p.presentation_id = so.presentation_id
                    WHERE so.legacy_medicine_id = %s
                    LIMIT 1
                    """,
                    (onemg_id,),
                )
                row = dst.fetchone()
                if row:
                    pres_id, bd_id, cd_id = str(row[0]), (str(row[1]) if row[1] else None), str(row[2])
            if not cd_id and abdm_gs and int(abdm_gs) in abdm_maps.get("cd_by_sctid", {}):
                cd_id = abdm_maps["cd_by_sctid"][int(abdm_gs)]
                dst.execute(
                    "SELECT presentation_id, branded_drug_id FROM gold.presentations WHERE clinical_drug_id = %s LIMIT 1",
                    (cd_id,),
                )
                row = dst.fetchone()
                if row:
                    pres_id, bd_id = str(row[0]), (str(row[1]) if row[1] else None)
            if not cd_id:
                cd_id = str(uuid.uuid5(_NS, f"clinical_drug:hospital:{tid_s}:{local_code}"))
                dst.execute(
                    """
                    INSERT INTO gold.clinical_drugs (clinical_drug_id, canonical_name, ingredient_count, source_id, batch_id)
                    VALUES (%s, %s, 0, %s, %s)
                    ON CONFLICT (clinical_drug_id) DO NOTHING
                    """,
                    (cd_id, gen_name or local_name, src_uid, batch_uid),
                )
            if not pres_id:
                pres_id = str(uuid.uuid5(_NS, f"presentation:hospital:{tid_s}:{local_code}"))
                dst.execute(
                    """
                    INSERT INTO gold.presentations (presentation_id, clinical_drug_id, branded_drug_id, presentation_name, source_id, batch_id)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (presentation_id) DO NOTHING
                    """,
                    (pres_id, cd_id, bd_id, local_name, src_uid, batch_uid),
                )

            smr_uid = str(uuid.uuid5(_NS, f"smr:hospital:{tid_s}:{local_code}"))
            dst.execute(
                """
                INSERT INTO gold.source_medicine_records (
                    source_record_uuid, tenant_id, source_id, external_record_id,
                    entity_scope, batch_id, source_version, raw_hash
                )
                VALUES (%s, %s, %s, %s, 'presentation', %s, 'silver_hospital', %s)
                ON CONFLICT (source_record_uuid) DO NOTHING
                """,
                (smr_uid, tid_s, src_uid, local_code, batch_uid, raw_hash),
            )

            formulary_uid = str(uuid.uuid5(_NS, f"formulary:{tid_s}:{local_code}"))
            eff_status = f_status if f_status in {"active", "restricted", "non_formulary", "retired"} else "active"
            eff_hash = row_hash or _sha256_text(f"{tid_s}:{local_code}:{local_name}:{eff_status}")
            dst.execute(
                """
                INSERT INTO gold.hospital_formulary (
                    formulary_id, tenant_id, source_record_uuid, source_id, batch_id,
                    local_drug_code, local_name, clinical_drug_id, branded_drug_id, presentation_id,
                    formulary_status, is_active, row_hash
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (tenant_id, local_drug_code) DO UPDATE
                SET source_record_uuid = EXCLUDED.source_record_uuid,
                    source_id = EXCLUDED.source_id,
                    batch_id = EXCLUDED.batch_id,
                    clinical_drug_id = EXCLUDED.clinical_drug_id,
                    branded_drug_id = EXCLUDED.branded_drug_id,
                    presentation_id = EXCLUDED.presentation_id,
                    local_name = EXCLUDED.local_name,
                    formulary_status = EXCLUDED.formulary_status,
                    is_active = EXCLUDED.is_active,
                    row_hash = EXCLUDED.row_hash
                """,
                (formulary_uid, tid_s, smr_uid, src_uid, batch_uid, local_code, local_name, cd_id, bd_id, pres_id, eff_status, is_act, eff_hash),
            )
            avail_st = "in_stock" if int(stock_qty or 0) > 0 else "out_of_stock"
            dst.execute(
                """
                INSERT INTO gold.hospital_pricing_stock (
                    pricing_stock_id, tenant_id, formulary_id, source_id, batch_id,
                    mrp, procurement_cost, stock_qty, availability_status, row_hash
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (tenant_id, formulary_id) DO UPDATE
                SET source_id = EXCLUDED.source_id,
                    batch_id = EXCLUDED.batch_id,
                    mrp = EXCLUDED.mrp,
                    procurement_cost = EXCLUDED.procurement_cost,
                    stock_qty = EXCLUDED.stock_qty,
                    availability_status = EXCLUDED.availability_status,
                    row_hash = EXCLUDED.row_hash
                """,
                (
                    str(uuid.uuid5(_NS, f"hps:{tid_s}:{local_code}")),
                    tid_s,
                    formulary_uid,
                    src_uid,
                    batch_uid,
                    mrp,
                    c_price,
                    stock_qty,
                    avail_st,
                    _sha256_text(f"{tid_s}:{local_code}:{mrp}:{c_price}:{stock_qty}"),
                ),
            )
            parsed_aliases = json.loads(aliases_json) if isinstance(aliases_json, str) else (aliases_json or [])
            current_alias_ids: list[str] = []
            for alias_txt in parsed_aliases:
                alias_uid = str(uuid.uuid5(_NS, f"ha:{tid_s}:{local_code}:{alias_txt}"))
                current_alias_ids.append(alias_uid)
                dst.execute(
                    """
                    INSERT INTO gold.hospital_aliases (
                        alias_id, tenant_id, formulary_id, presentation_id,
                        alias_text, alias_kind, source_id, batch_id
                    )
                    VALUES (%s, %s, %s, %s, %s, 'local_name', %s, %s)
                    ON CONFLICT (alias_id) DO UPDATE
                    SET presentation_id = EXCLUDED.presentation_id,
                        batch_id = EXCLUDED.batch_id
                    """,
                    (
                        alias_uid,
                        tid_s,
                        formulary_uid,
                        pres_id,
                        alias_txt,
                        src_uid,
                        batch_uid,
                    ),
                )
            if current_alias_ids:
                dst.execute(
                    """
                    DELETE FROM gold.hospital_aliases
                    WHERE tenant_id = %s
                      AND formulary_id = %s
                      AND NOT (alias_id = ANY(%s::uuid[]))
                    """,
                    (tid_s, formulary_uid, current_alias_ids),
                )
            else:
                dst.execute(
                    "DELETE FROM gold.hospital_aliases WHERE tenant_id = %s AND formulary_id = %s",
                    (tid_s, formulary_uid),
                )
            loaded += 1

        # Reconcile formulary items, pricing/stock, and aliases removed from Silver for each tenant
        for tid_s, active_codes in seen_codes_by_tenant.items():
            if active_codes:
                code_list = sorted(active_codes)
                dst.execute(
                    """
                    UPDATE gold.hospital_formulary
                    SET is_active = FALSE,
                        formulary_status = 'retired'
                    WHERE tenant_id = %s
                      AND NOT (local_drug_code = ANY(%s))
                      AND (is_active = TRUE OR formulary_status <> 'retired')
                    """,
                    (tid_s, code_list),
                )
                dst.execute(
                    """
                    UPDATE gold.hospital_pricing_stock hps
                    SET stock_qty = 0,
                        availability_status = 'out_of_stock'
                    FROM gold.hospital_formulary hf
                    WHERE hps.formulary_id = hf.formulary_id
                      AND hps.tenant_id = %s
                      AND NOT (hf.local_drug_code = ANY(%s))
                    """,
                    (tid_s, code_list),
                )
                dst.execute(
                    """
                    DELETE FROM gold.hospital_aliases ha
                    USING gold.hospital_formulary hf
                    WHERE ha.formulary_id = hf.formulary_id
                      AND ha.tenant_id = %s
                      AND NOT (hf.local_drug_code = ANY(%s))
                    """,
                    (tid_s, code_list),
                )
            else:
                dst.execute(
                    """
                    UPDATE gold.hospital_formulary
                    SET is_active = FALSE,
                        formulary_status = 'retired'
                    WHERE tenant_id = %s
                      AND (is_active = TRUE OR formulary_status <> 'retired')
                    """,
                    (tid_s,),
                )
                dst.execute(
                    """
                    UPDATE gold.hospital_pricing_stock
                    SET stock_qty = 0,
                        availability_status = 'out_of_stock'
                    WHERE tenant_id = %s
                    """,
                    (tid_s,),
                )
                dst.execute(
                    "DELETE FROM gold.hospital_aliases WHERE tenant_id = %s",
                    (tid_s,),
                )
        target_conn.commit()
    return loaded


def sync_gold_v2_from_silver(
    *,
    dsn: str,
    silver_abdm_schema: str = "silver_abdm",
    silver_hospital_schema: str = "silver_hospital",
    onemg_dsn: str | None = None,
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

        abdm_maps = _load_abdm_from_silver(conn, silver_abdm_schema=silver_abdm_schema)
        if _table_exists(conn, "gold", "medicines"):
            _load_onemg(conn, onemg_dsn or dsn, abdm_maps)
        hospital_loaded = _load_hospital_from_silver(conn, abdm_maps, silver_hospital_schema=silver_hospital_schema)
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


def _bump_cache_epoch_after_gold_publish() -> bool:
    """Invalidate distributed Redis catalog cache epochs after Gold v2 publication."""
    if os.getenv("REDIS_ENABLED", "").strip().lower() not in {"1", "true", "yes"}:
        return False
    redis_url = (os.getenv("REDIS_URL") or "").strip()
    if not redis_url:
        return False
    try:
        import redis
        from pharma_core.cache import RedisCacheManager

        client = redis.Redis.from_url(redis_url, decode_responses=True, socket_timeout=2.0)
        mgr = RedisCacheManager(client, key_prefix=os.getenv("REDIS_KEY_PREFIX") or "pharma:v2")
        mgr.bump_catalog_epoch()
        logger.info("Bumped Redis catalog cache epoch after Gold v2 publication.")
        return True
    except Exception as exc:
        logger.warning("Redis catalog cache epoch bump skipped: %s", exc)
        return False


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
