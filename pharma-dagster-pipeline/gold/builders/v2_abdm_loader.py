"""ABDM Gold v2 loaders (source DB and Silver DLT -> Gold v2)."""

from __future__ import annotations

from collections import defaultdict
import logging
from typing import Any
import uuid

import psycopg
from psycopg import sql

from gold.builders.v2_common import (
    BATCH_ABDM_ID,
    SOURCE_ABDM_ID,
    _NS,
    _base_substance,
    _complete_ingestion_batch,
    _create_ingestion_batch,
    _db_name_from_dsn,
    _executemany_batched,
    _extract_abdm_strengths,
    _form_family,
    _norm_unit,
    _release_tag,
    _sha256_row,
    _slug,
    _table_exists,
)
from silver.normalization.abdm_normalize import parse_abdm_multi_ingredient_strengths

logger = logging.getLogger(__name__)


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



def _load_abdm_from_silver(
    target_conn: psycopg.Connection,
    silver_abdm_schema: str = "silver_abdm",
    *,
    complete_snapshot: bool = True,
    run_id: str | None = None,
    source_version: str = "silver_abdm",
    artifact_uri: str | None = None,
) -> dict[str, Any]:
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

    has_substances_tbl = _table_exists(target_conn, silver_abdm_schema, "abdm_substances")
    has_cdi_tbl = _table_exists(target_conn, silver_abdm_schema, "abdm_clinical_drug_ingredients")
    has_routes_tbl = _table_exists(target_conn, silver_abdm_schema, "abdm_routes")
    has_cdr_tbl = _table_exists(target_conn, silver_abdm_schema, "abdm_clinical_drug_routes")
    if not has_substances_tbl or not has_cdi_tbl:
        raise RuntimeError(
            f"Incomplete ABDM Silver snapshot in {silver_abdm_schema}: "
            "abdm_substances and abdm_clinical_drug_ingredients are required to publish Gold safely."
        )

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
        run_batch_id, _ = _create_ingestion_batch(
            dst,
            source_id=SOURCE_ABDM_ID,
            source_code="abdm",
            source_version=source_version,
            run_id=run_id,
            snomed_edition="India Edition",
            snomed_release_version=source_version,
            artifact_uri=artifact_uri,
        )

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
                df_rows.append((uid, sc, clean_name, "India Edition", source_version, True, SOURCE_ABDM_ID, run_batch_id))
            _executemany_batched(
                dst,
                """
                INSERT INTO gold.dose_forms (dose_form_id, snomed_sctid, name, snomed_edition, snomed_release_version, snomed_is_active, source_id, batch_id)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (snomed_sctid) DO UPDATE SET
                    name = EXCLUDED.name,
                    snomed_release_version = EXCLUDED.snomed_release_version,
                    batch_id = EXCLUDED.batch_id
                WHERE gold.dose_forms.name IS DISTINCT FROM EXCLUDED.name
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
                rt_rows.append((uid, sc, (name or f"Route {sc}").strip(), "India Edition", source_version, True, SOURCE_ABDM_ID, run_batch_id))
            _executemany_batched(
                dst,
                """
                INSERT INTO gold.routes_of_administration (route_id, snomed_sctid, name, snomed_edition, snomed_release_version, snomed_is_active, source_id, batch_id)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (snomed_sctid) DO UPDATE SET
                    name = EXCLUDED.name,
                    snomed_release_version = EXCLUDED.snomed_release_version,
                    batch_id = EXCLUDED.batch_id
                WHERE gold.routes_of_administration.name IS DISTINCT FROM EXCLUDED.name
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
                bf_rows.append((uid, sc, (name or f"Product {sc}").strip(), SOURCE_ABDM_ID, run_batch_id))
            _executemany_batched(
                dst,
                """
                INSERT INTO gold.brand_families (brand_family_id, abdm_product_sctid, family_name, source_id, batch_id)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (abdm_product_sctid) DO UPDATE SET
                    family_name = EXCLUDED.family_name,
                    batch_id = EXCLUDED.batch_id
                WHERE gold.brand_families.family_name IS DISTINCT FROM EXCLUDED.family_name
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
                party_rows.append((uid, sc, clean_name, slug, country, SOURCE_ABDM_ID, run_batch_id))
            _executemany_batched(
                dst,
                """
                INSERT INTO gold.parties (party_id, abdm_supplier_sctid, party_name, normalized_slug, country, source_id, batch_id)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (abdm_supplier_sctid) DO UPDATE SET
                    party_name = EXCLUDED.party_name,
                    country = COALESCE(EXCLUDED.country, gold.parties.country),
                    batch_id = EXCLUDED.batch_id
                WHERE gold.parties.party_name IS DISTINCT FROM EXCLUDED.party_name
                   OR gold.parties.country IS DISTINCT FROM COALESCE(EXCLUDED.country, gold.parties.country)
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
                ing_rows.append((uid, sc, clean_name, slug, "India Edition", source_version, True, cas, unii, mf, mw, smiles, inchi, iupac, desc, tox, SOURCE_ABDM_ID, run_batch_id))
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
                ON CONFLICT (snomed_sctid) DO UPDATE SET
                    ingredient_name = EXCLUDED.ingredient_name,
                    cas_number = COALESCE(EXCLUDED.cas_number, gold.ingredients.cas_number),
                    unii = COALESCE(EXCLUDED.unii, gold.ingredients.unii),
                    molecular_formula = COALESCE(EXCLUDED.molecular_formula, gold.ingredients.molecular_formula),
                    molecular_weight = COALESCE(EXCLUDED.molecular_weight, gold.ingredients.molecular_weight),
                    smiles = COALESCE(EXCLUDED.smiles, gold.ingredients.smiles),
                    inchi = COALESCE(EXCLUDED.inchi, gold.ingredients.inchi),
                    iupac_name = COALESCE(EXCLUDED.iupac_name, gold.ingredients.iupac_name),
                    description = COALESCE(EXCLUDED.description, gold.ingredients.description),
                    toxicity = COALESCE(EXCLUDED.toxicity, gold.ingredients.toxicity),
                    snomed_release_version = EXCLUDED.snomed_release_version,
                    batch_id = EXCLUDED.batch_id
                WHERE gold.ingredients.ingredient_name IS DISTINCT FROM EXCLUDED.ingredient_name
                   OR gold.ingredients.cas_number IS DISTINCT FROM COALESCE(EXCLUDED.cas_number, gold.ingredients.cas_number)
                   OR gold.ingredients.description IS DISTINCT FROM COALESCE(EXCLUDED.description, gold.ingredients.description)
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
            base_ing_sig: list[tuple[str, float, str, float | None, str | None]] = []
            sctid_ing_sig: list[tuple[str, float, str, float | None, str | None]] = []
            sig_complete = bool(sub_items)
            for idx_i, item in enumerate(sub_items):
                ss_i, iname_i, _sr, sv_i, su_i, smg_i, dv_i, du_i = item
                fb_i = fallback_strengths[idx_i] if idx_i < len(fallback_strengths) else {}
                u_val = sv_i if sv_i is not None else fb_i.get("strength_value")
                u_unit = su_i or fb_i.get("strength_unit")
                u_mg = smg_i if smg_i is not None else fb_i.get("strength_mg")
                u_dv = dv_i if dv_i is not None else fb_i.get("denominator_value")
                u_du = du_i or fb_i.get("denominator_unit")
                nv_i, nu_i, calc_mg_i = _norm_unit(u_val, u_unit)
                final_mg_i = None if u_du else (float(u_mg) if u_mg is not None else calc_mg_i)
                if final_mg_i is not None:
                    sig_val, sig_unit = round(final_mg_i, 4), "mg"
                elif nv_i is not None and nu_i:
                    sig_val, sig_unit = round(float(nv_i), 4), nu_i
                else:
                    sig_complete = False
                    break
                du_norm = str(u_du).strip().lower() if u_du else None
                dv_norm = round(float(u_dv), 4) if (du_norm and u_dv is not None) else None
                base_ing_sig.append((_base_substance(iname_i), sig_val, sig_unit, dv_norm, du_norm))
                sctid_ing_sig.append((f"sctid:{int(ss_i)}", sig_val, sig_unit, dv_norm, du_norm))

            cd_form = _form_family(df_name or clean_name)
            cd_rel = _release_tag(f"{df_name} {clean_name}")
            cd_strengths = _extract_abdm_strengths(clean_name)
            base_key = tuple(sorted(_base_substance(iname) for iname in inames if _base_substance(iname)))
            if base_key:
                maps["abdm_cd_index"][base_key].append(
                    (uid, gs, clean_name, cd_form, cd_rel, cd_strengths, base_ing_sig if sig_complete else [])
                )
            sctid_key = tuple(sorted(item[0] for item in sub_items))
            if sctid_key:
                maps["abdm_cd_sctid_index"][sctid_key].append(
                    (uid, gs, clean_name, cd_form, cd_rel, cd_strengths, sctid_ing_sig if sig_complete else [])
                )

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
                    uid, gs, clean_name, resolved_salt, "India Edition", source_version, True,
                    int(ing_cnt or len(sub_items)), df_uuid, trole, ind, contra, cls_txt, reg_src,
                    SOURCE_ABDM_ID, run_batch_id,
                )
            )
            smr_uuid = str(uuid.uuid5(_NS, f"smr:abdm:clinical_drug:{gs}"))
            smr_rows.append((smr_uuid, None, SOURCE_ABDM_ID, str(gs), "clinical_drug", run_batch_id, source_version, raw_hash))
            cw_uuid = str(uuid.uuid5(_NS, f"cw:abdm:clinical_drug:{gs}"))
            cw_rows.append((cw_uuid, smr_uuid, None, SOURCE_ABDM_ID, "clinical_drug", uid, "built_in_sctid", 1.0, "auto_approved", run_batch_id, raw_hash))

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
            ON CONFLICT (source_record_uuid) DO UPDATE SET
                batch_id = EXCLUDED.batch_id,
                source_version = EXCLUDED.source_version,
                raw_hash = EXCLUDED.raw_hash,
                source_updated_at = NOW()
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
            ON CONFLICT (crosswalk_id) DO UPDATE SET
                batch_id = EXCLUDED.batch_id,
                row_hash = EXCLUDED.row_hash
            WHERE gold.canonical_crosswalk.row_hash IS DISTINCT FROM EXCLUDED.row_hash
            """,
            cw_rows,
            "silver_abdm.canonical_crosswalk",
        )

        if has_cdr_tbl:
            if not has_routes_tbl:
                raise RuntimeError(
                    f"Incomplete ABDM Silver snapshot in {silver_abdm_schema}: "
                    "abdm_clinical_drug_routes present without abdm_routes."
                )
            src.execute(sql.SQL("SELECT abdm_generic_sctid, route_sctid FROM {s}.abdm_clinical_drug_routes").format(s=s_id))
            cdr_rows = []
            unresolved_routes: list[tuple[int, int]] = []
            for gs, rs in src.fetchall():
                gs_i, rs_i = int(gs), int(rs)
                if gs_i not in cd_by_sctid:
                    continue
                if rs_i not in rt_by_sctid:
                    unresolved_routes.append((gs_i, rs_i))
                    continue
                cdr_rows.append((cd_by_sctid[gs_i], rt_by_sctid[rs_i], SOURCE_ABDM_ID, run_batch_id))

            if unresolved_routes:
                raise RuntimeError(
                    f"Aborted ABDM route reconciliation: {len(unresolved_routes)} unresolved route SCTID(s) "
                    f"(e.g. generic={unresolved_routes[0][0]}, route={unresolved_routes[0][1]}); "
                    "existing Gold routes preserved."
                )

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
            if cd_by_sctid and complete_snapshot:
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
        unresolved_ingredients: list[tuple[int, int]] = []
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
                if ss not in ing_by_sctid:
                    unresolved_ingredients.append((gs, ss))
                    continue
                cdi_rows.append((
                    cd_u, ing_by_sctid[ss], order_i, iname,
                    use_raw, use_val, use_unit, final_mg, n_val, n_unit, use_d_val, use_d_unit,
                    SOURCE_ABDM_ID, run_batch_id,
                ))

        if unresolved_ingredients:
            raise RuntimeError(
                f"Aborted ABDM ingredient reconciliation: {len(unresolved_ingredients)} unresolved substance SCTID(s) "
                f"(e.g. generic={unresolved_ingredients[0][0]}, substance={unresolved_ingredients[0][1]}); "
                "existing Gold ingredients preserved."
            )

        if cd_by_sctid and not has_cdr_tbl:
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
        if cd_by_sctid and complete_snapshot:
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
                bd_rows.append((bd_u, bs, cd_u, bf_u, sup_u, clean_name, lic_no, lic_st, excip, SOURCE_ABDM_ID, run_batch_id))
                if cd_u is not None:
                    p_u = str(uuid.uuid5(_NS, f"abdm:presentation:{bs}"))
                    pres_rows.append((p_u, cd_u, bd_u, sup_u, clean_name, SOURCE_ABDM_ID, run_batch_id))
            _executemany_batched(
                dst,
                """
                INSERT INTO gold.branded_drugs (
                    branded_drug_id, abdm_brand_sctid, clinical_drug_id, brand_family_id,
                    supplier_id, brand_drug_name, license_number, license_status, excipient,
                    source_id, batch_id
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (abdm_brand_sctid) DO UPDATE SET
                    brand_family_id = EXCLUDED.brand_family_id,
                    supplier_id = EXCLUDED.supplier_id,
                    brand_drug_name = EXCLUDED.brand_drug_name,
                    license_number = EXCLUDED.license_number,
                    license_status = EXCLUDED.license_status,
                    excipient = EXCLUDED.excipient,
                    batch_id = EXCLUDED.batch_id
                WHERE gold.branded_drugs.brand_drug_name IS DISTINCT FROM EXCLUDED.brand_drug_name
                   OR gold.branded_drugs.supplier_id IS DISTINCT FROM EXCLUDED.supplier_id
                   OR gold.branded_drugs.brand_family_id IS DISTINCT FROM EXCLUDED.brand_family_id
                   OR gold.branded_drugs.license_number IS DISTINCT FROM EXCLUDED.license_number
                   OR gold.branded_drugs.license_status IS DISTINCT FROM EXCLUDED.license_status
                   OR gold.branded_drugs.excipient IS DISTINCT FROM EXCLUDED.excipient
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
                ON CONFLICT (presentation_id) DO UPDATE SET
                    manufacturer_id = EXCLUDED.manufacturer_id,
                    presentation_name = EXCLUDED.presentation_name,
                    batch_id = EXCLUDED.batch_id
                WHERE gold.presentations.presentation_name IS DISTINCT FROM EXCLUDED.presentation_name
                   OR gold.presentations.manufacturer_id IS DISTINCT FROM EXCLUDED.manufacturer_id
                """,
                pres_rows,
                "silver_abdm.presentations",
            )
        _complete_ingestion_batch(dst, run_batch_id, len(cd_rows))
        target_conn.commit()

    return maps


