"""Tata 1mg (pharma_db.gold v1) -> Gold v2 loader."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timedelta, timezone
import json
import logging
import re
from typing import Any
import uuid

import psycopg

from gold.builders.v2_common import (
    BATCH_ONEMG_ID,
    SOURCE_ONEMG_ID,
    _NS,
    _base_substance,
    _complete_ingestion_batch,
    _create_ingestion_batch,
    _db_name_from_dsn,
    _executemany_batched,
    _match_abdm_clinical_drug,
    _norm_unit,
    _resolve_snomed_substance_aliases,
    _sha256_row,
    _sha256_text,
    _slug,
)

logger = logging.getLogger(__name__)


def _load_onemg(
    target_conn: psycopg.Connection,
    onemg_dsn: str,
    abdm_maps: dict[str, Any],
    *,
    run_id: str | None = None,
    source_version: str = "pharma_db_gold_v1",
    artifact_uri: str | None = None,
) -> None:
    """Load Tata 1mg (pharma_db.gold v1, 537 medicines with strength_mg) into Gold v2."""
    logger.info("Loading Tata 1mg (v1 gold) from %s ...", _db_name_from_dsn(onemg_dsn))
    dose_form_by_name = dict(abdm_maps["dose_form_by_name"])
    party_by_slug = dict(abdm_maps["party_by_slug"])
    ing_by_slug = dict(abdm_maps["ingredient_by_slug"])
    abdm_cd_index = abdm_maps["abdm_cd_index"]
    fresh_until = datetime.now(timezone.utc) + timedelta(days=30)
    linked_abdm_count = 0

    with psycopg.connect(onemg_dsn) as src_conn, src_conn.cursor() as src, target_conn.cursor() as dst:
        run_batch_id, _ = _create_ingestion_batch(
            dst,
            source_id=SOURCE_ONEMG_ID,
            source_code="tata_1mg",
            source_version=source_version,
            run_id=run_id,
            artifact_uri=artifact_uri,
        )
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
                new_parties.append((uid, clean, slug, addr, pin, SOURCE_ONEMG_ID, run_batch_id))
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
                new_ings.append((uid, clean, use_slug, SOURCE_ONEMG_ID, run_batch_id))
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
        snomed_review_candidates: list[dict[str, Any]] = []
        snomed_alias_sctids = _resolve_snomed_substance_aliases(
            target_conn,
            unmatched_ing_names,
            abdm_ing_by_sctid,
            review_candidates_out=snomed_review_candidates,
        )
        snomed_review_terms = {
            str(c.get("term") or "").strip().lower()
            for c in snomed_review_candidates
            if c.get("term")
        }
        if snomed_review_candidates:
            logger.info(
                "Flagged %d Snowstorm synonym candidate(s) for manual review (not auto-approved).",
                len(snomed_review_candidates),
            )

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
                    new_dfs.append((df_uid, dosage_form.strip(), SOURCE_ONEMG_ID, run_batch_id))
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
            needs_snomed_review = False
            for item in dedup_ings:
                iname_l = (item[2] or "").strip().lower()
                if iname_l in snomed_review_terms:
                    needs_snomed_review = True
                sc = snomed_alias_sctids.get(iname_l) or ing_sctid_by_name.get(iname_l)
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
                ing_sctids=sctid_list if len(sctid_list) == len(dedup_ings) else None,
            )
            if matched_abdm is not None:
                cd_u = matched_abdm[0]
                linked_abdm_count += 1
                cw_conf = 0.9500
                cw_method = "deterministic_rule"
            else:
                cd_u = str(uuid.uuid5(_NS, f"onemg:clinical_drug:{med_id}"))
                cw_conf = 0.0000
                cw_method = "source_self_presentation"

            bd_u = str(uuid.uuid5(_NS, f"onemg:branded_drug:{med_id}"))
            p_u = str(uuid.uuid5(_NS, f"onemg:presentation:{med_id}"))
            smr_u = str(uuid.uuid5(_NS, f"smr:onemg:offer:{med_id}"))
            cw_u = str(uuid.uuid5(_NS, f"cw:onemg:pres:{med_id}"))
            off_u = str(uuid.uuid5(_NS, f"offer:onemg:{med_id}"))

            cd_by_med[med_id] = cd_u
            pres_by_med[med_id] = p_u

            if matched_abdm is None:
                cd_rows.append(
                    (cd_u, (gen_name or salt_comp or med_name or med_id).strip(), salt_comp, len(dedup_ings), df_uid, t_class, SOURCE_ONEMG_ID, run_batch_id)
                )
                for idx, (ing_u, _ord, ing_name, s_raw, s_val, s_unit, s_mg) in enumerate(dedup_ings, start=1):
                    n_val, n_unit, calc_mg = _norm_unit(s_val, s_unit)
                    use_mg = float(s_mg) if s_mg is not None else calc_mg
                    cdi_rows.append(
                        (cd_u, ing_u, idx, ing_name, s_raw, s_val, s_unit, use_mg, n_val, n_unit, SOURCE_ONEMG_ID, run_batch_id)
                    )

            bd_rows.append((bd_u, cd_u, mfr_by_med.get(med_id), (brand_name or med_name or med_id).strip(), SOURCE_ONEMG_ID, run_batch_id))
            use_pack_qty = pack_qty if (pack_qty is not None and pack_unit) else None
            use_pack_unit = pack_unit if use_pack_qty is not None else None
            pres_rows.append(
                (p_u, cd_u, bd_u, mfr_by_med.get(med_id), mkt_by_med.get(med_id), (med_name or med_id).strip(), use_pack_qty, use_pack_unit, pack_type, rx_req, SOURCE_ONEMG_ID, run_batch_id)
            )
            raw_h = r_hash or _sha256_row({"medicine_id": med_id, "name": med_name})
            cont_h = c_hash or _sha256_text(med_name or med_id)
            smr_rows.append((smr_u, None, SOURCE_ONEMG_ID, med_id, "offer", run_batch_id, source_version, src_url, raw_h, src_updated, fresh_until))
            cw_status = "pending_review" if (needs_snomed_review and matched_abdm is None) else "auto_approved"
            cw_rows.append((cw_u, smr_u, None, SOURCE_ONEMG_ID, "presentation", p_u, cw_method, cw_conf, cw_status, run_batch_id, raw_h))
            offer_rows.append(
                (
                    off_u, smr_u, p_u, SOURCE_ONEMG_ID, run_batch_id, med_id, (med_name or med_id).strip(),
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
            ON CONFLICT (clinical_drug_id) DO UPDATE SET
                canonical_name = EXCLUDED.canonical_name,
                salt_composition_display = EXCLUDED.salt_composition_display,
                ingredient_count = EXCLUDED.ingredient_count,
                dose_form_id = COALESCE(EXCLUDED.dose_form_id, gold.clinical_drugs.dose_form_id),
                therapeutic_role = COALESCE(EXCLUDED.therapeutic_role, gold.clinical_drugs.therapeutic_role),
                batch_id = EXCLUDED.batch_id
            WHERE gold.clinical_drugs.source_id = EXCLUDED.source_id
              AND (
                  gold.clinical_drugs.canonical_name IS DISTINCT FROM EXCLUDED.canonical_name
                  OR gold.clinical_drugs.salt_composition_display IS DISTINCT FROM EXCLUDED.salt_composition_display
                  OR gold.clinical_drugs.ingredient_count IS DISTINCT FROM EXCLUDED.ingredient_count
                  OR gold.clinical_drugs.dose_form_id IS DISTINCT FROM COALESCE(EXCLUDED.dose_form_id, gold.clinical_drugs.dose_form_id)
              )
            """,
            cd_rows,
            "onemg.clinical_drugs",
        )
        if cd_rows:
            dst.execute(
                "CREATE TEMP TABLE IF NOT EXISTS _tmp_onemg_cd (clinical_drug_id uuid PRIMARY KEY) ON COMMIT DROP"
            )
            dst.execute("TRUNCATE _tmp_onemg_cd")
            _executemany_batched(
                dst,
                "INSERT INTO _tmp_onemg_cd (clinical_drug_id) VALUES (%s) ON CONFLICT DO NOTHING",
                [(r[0],) for r in cd_rows],
                "onemg.tmp_cd",
            )
            dst.execute(
                "CREATE TEMP TABLE IF NOT EXISTS _tmp_onemg_cdi (clinical_drug_id uuid, ingredient_id uuid) ON COMMIT DROP"
            )
            dst.execute("TRUNCATE _tmp_onemg_cdi")
            if cdi_rows:
                _executemany_batched(
                    dst,
                    "INSERT INTO _tmp_onemg_cdi (clinical_drug_id, ingredient_id) VALUES (%s, %s)",
                    [(r[0], r[1]) for r in cdi_rows],
                    "onemg.tmp_cdi",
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
            ON CONFLICT (clinical_drug_id, ingredient_id) DO UPDATE SET
                ingredient_order = EXCLUDED.ingredient_order,
                ingredient_name = EXCLUDED.ingredient_name,
                strength_raw = EXCLUDED.strength_raw,
                strength_value = EXCLUDED.strength_value,
                strength_unit = EXCLUDED.strength_unit,
                strength_mg = EXCLUDED.strength_mg,
                normalized_value = EXCLUDED.normalized_value,
                normalized_unit = EXCLUDED.normalized_unit,
                batch_id = EXCLUDED.batch_id
            WHERE gold.clinical_drug_ingredients.source_id = EXCLUDED.source_id
              AND (
                  gold.clinical_drug_ingredients.ingredient_order IS DISTINCT FROM EXCLUDED.ingredient_order
                  OR gold.clinical_drug_ingredients.ingredient_name IS DISTINCT FROM EXCLUDED.ingredient_name
                  OR gold.clinical_drug_ingredients.strength_raw IS DISTINCT FROM EXCLUDED.strength_raw
                  OR gold.clinical_drug_ingredients.strength_mg IS DISTINCT FROM EXCLUDED.strength_mg
              )
            """,
            cdi_rows,
            "onemg.clinical_drug_ingredients",
        )
        if cd_rows:
            dst.execute(
                """
                DELETE FROM gold.clinical_drug_ingredients cdi
                WHERE cdi.source_id = %s
                  AND EXISTS (SELECT 1 FROM _tmp_onemg_cd c WHERE c.clinical_drug_id = cdi.clinical_drug_id)
                  AND NOT EXISTS (
                      SELECT 1 FROM _tmp_onemg_cdi t
                      WHERE t.clinical_drug_id = cdi.clinical_drug_id AND t.ingredient_id = cdi.ingredient_id
                  )
                """,
                (SOURCE_ONEMG_ID,),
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
                img_rows.append((p_u, url, s3k, surl, lpath, bool(is_p), max(1, int(ord_i or 1)), SOURCE_ONEMG_ID, run_batch_id))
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
            [(cd_by_med[m], SOURCE_ONEMG_ID, run_batch_id, max(1, int(o or 1)), t, _sha256_text(t.strip().lower()), rh or _sha256_text(t)) for m, o, t, rh in src.fetchall() if m in cd_by_med and t],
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
            [(cd_by_med[m], SOURCE_ONEMG_ID, run_batch_id, max(1, int(o or 1)), t, _sha256_text(t.strip().lower()), rh or _sha256_text(t)) for m, o, t, rh in src.fetchall() if m in cd_by_med and t],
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
            [(cd_by_med[m], SOURCE_ONEMG_ID, run_batch_id, max(1, int(o or 1)), t, _sha256_text(t.strip().lower()), rh or _sha256_text(t)) for m, o, t, rh in src.fetchall() if m in cd_by_med and t],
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
            [(cd_by_med[m], SOURCE_ONEMG_ID, run_batch_id, f, sev, eff, adv, _sha256_text(f"{f}|{sev}|{eff}|{adv}".lower()), rh or _sha256_text(str(f))) for m, f, sev, eff, adv, rh in src.fetchall() if m in cd_by_med and f],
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
            [(cd_by_med[m], SOURCE_ONEMG_ID, run_batch_id, max(1, int(o or 1)), d, sev, rt, eff, adv, _sha256_text(f"{d}|{sev}|{eff}|{adv}".lower()), rh or _sha256_text(str(d))) for m, o, d, sev, rt, eff, adv, rh in src.fetchall() if m in cd_by_med and d],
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
            safety_rows.append((cd_u, SOURCE_ONEMG_ID, run_batch_id, itype.strip().lower(), st, desc, is_curr, json.dumps(add_d or {}), ch, rh or ch))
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
        _complete_ingestion_batch(dst, run_batch_id, len(meds))
        target_conn.commit()


