"""Hospital formulary (silver_hospital) -> Gold v2 loader."""

from __future__ import annotations

import json
import logging
from typing import Any
import uuid

import psycopg
from psycopg import sql

from gold.builders.v2_common import (
    _NS,
    _complete_ingestion_batch,
    _create_ingestion_batch,
    _executemany_batched,
    _sha256_row,
    _sha256_text,
    _table_exists,
)

logger = logging.getLogger(__name__)


def _load_hospital_from_silver(
    target_conn: psycopg.Connection,
    abdm_maps: dict[str, Any],
    silver_hospital_schema: str = "silver_hospital",
    *,
    run_id: str | None = None,
    source_version: str = "silver_hospital",
    artifact_uri: str | None = None,
) -> int:
    """Load tenant-isolated `silver_hospital.*` formulary/pricing/aliases into Gold v2."""
    if not _table_exists(target_conn, silver_hospital_schema, "hospital_formulary_items"):
        logger.info("Schema %s.hospital_formulary_items not found; skipping Hospital Silver -> Gold v2.", silver_hospital_schema)
        return 0

    s_id = sql.Identifier(silver_hospital_schema)
    loaded = 0
    seen_codes_by_tenant: dict[str, set[str]] = {}
    batch_by_tenant: dict[str, str] = {}
    count_by_tenant: dict[str, int] = {}
    with target_conn.cursor() as src, target_conn.cursor() as dst:
        src.execute(sql.SQL("SELECT tenant_id, tenant_code, tenant_name FROM {s}.hospital_tenants").format(s=s_id))
        tenants = src.fetchall()
        for tid, tcode, tname in tenants:
            tid_s = str(tid)
            seen_codes_by_tenant.setdefault(tid_s, set())
            src_uid = str(uuid.uuid5(_NS, f"source:hospital:{tcode}"))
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
            batch_uid, _ = _create_ingestion_batch(
                dst,
                source_id=src_uid,
                source_code=f"hospital:{tcode}",
                source_version=source_version,
                tenant_id=tid_s,
                run_id=run_id,
                artifact_uri=artifact_uri,
            )
            batch_by_tenant[tid_s] = batch_uid
            count_by_tenant[tid_s] = 0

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
            batch_uid = batch_by_tenant.get(tid_s) or str(uuid.uuid5(_NS, f"batch:hospital:{tcode}:silver"))
            count_by_tenant[tid_s] = count_by_tenant.get(tid_s, 0) + 1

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
                VALUES (%s, %s, %s, %s, 'presentation', %s, %s, %s)
                ON CONFLICT (source_record_uuid) DO UPDATE SET
                    batch_id = EXCLUDED.batch_id,
                    source_version = EXCLUDED.source_version,
                    raw_hash = EXCLUDED.raw_hash,
                    source_updated_at = NOW()
                """,
                (smr_uid, tid_s, src_uid, local_code, batch_uid, source_version, raw_hash),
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
        for tid_s, b_uid in batch_by_tenant.items():
            _complete_ingestion_batch(dst, b_uid, count_by_tenant.get(tid_s, 0))
        target_conn.commit()
    return loaded


