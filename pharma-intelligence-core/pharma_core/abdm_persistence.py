"""Transactional, fail-safe Gold v2 write-back persistence for live ABDM Drug Registry records."""

from __future__ import annotations

from contextlib import contextmanager
import hashlib
import json
import logging
import re
from typing import Any, Callable, Iterator, Sequence
import uuid

from psycopg_pool import ConnectionPool

from pharma_core.context import CoreConfig, assert_safe_identifier

logger = logging.getLogger(__name__)

# Matches Gold v2 builder UUIDv5 namespace so live records & Silver->Gold batch loads merge cleanly.
_NS = uuid.UUID("7f3d5f1c-5b2e-4f19-9a0b-1c8e2d3f4a5b")
SOURCE_ABDM_ID = str(uuid.uuid5(_NS, "source:abdm"))
BATCH_ABDM_LIVE_ID = str(uuid.uuid5(_NS, "batch:abdm:live_api"))
_SLUG_RE = re.compile(r"[^a-z0-9]+")


def _slug(text: str | None, fallback: str) -> str:
    if not text:
        return fallback
    s = _SLUG_RE.sub("-", text.strip().lower()).strip("-")
    return s or fallback


def _sha256_row(obj: Any) -> str:
    raw = json.dumps(obj, sort_keys=True, default=str, ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _parse_sctid(val: Any) -> int | None:
    s = str(val or "").strip()
    if s.isdigit():
        num = int(s)
        if 0 < num <= 9_223_372_036_854_775_807:
            return num
    return None


class AbdmLivePersister:
    """Persists fetched ABDM live items into Gold v2 tables using a dedicated read-write pool.

    Never uses the read-only `app_reader` pool. When disabled or unavailable, returns items
    unchanged without blocking live API responses.
    """

    def __init__(
        self,
        *,
        pool: ConnectionPool | None = None,
        conn_factory: Callable[[], Any] | None = None,
        gold_schema: str = "gold",
        auto_approve: bool = False,
    ) -> None:
        self._pool = pool
        self._conn_factory = conn_factory
        self.g = assert_safe_identifier(gold_schema)
        self.auto_approve = bool(auto_approve)

    @classmethod
    def from_config(cls, config: CoreConfig, writer_pool: ConnectionPool | None) -> "AbdmLivePersister | None":
        if writer_pool is None:
            return None
        return cls(
            pool=writer_pool,
            gold_schema=config.gold_schema,
            auto_approve=config.abdm_live_auto_approve,
        )

    @property
    def enabled(self) -> bool:
        return self._pool is not None or self._conn_factory is not None

    @contextmanager
    def _connection(self) -> Iterator[Any]:
        if self._pool is not None:
            with self._pool.connection() as conn:
                yield conn
            return
        if self._conn_factory is not None:
            conn = self._conn_factory()
            try:
                yield conn
            finally:
                close_fn = getattr(conn, "close", None)
                if callable(close_fn):
                    close_fn()
            return
        raise RuntimeError("No database connection configured for AbdmLivePersister.")

    def _ensure_abdm_source_and_batch(self, cur: Any) -> None:
        g = self.g
        cur.execute(
            f"""
            INSERT INTO {g}.sources (
                source_id, source_code, source_name, source_type,
                owner_tenant_id, visibility_scope, trust_priority, is_active
            )
            VALUES (%s, 'abdm', 'ABDM Drug Registry', 'national_registry', NULL, 'global', 10, TRUE)
            ON CONFLICT (source_id) DO NOTHING
            """,
            (SOURCE_ABDM_ID,),
        )
        cur.execute(
            f"""
            INSERT INTO {g}.source_policies (
                source_id, redistribution_allowed, clinical_display_allowed,
                commercial_display_allowed, deletion_policy
            )
            VALUES (%s, TRUE, TRUE, TRUE, 'soft_supersede')
            ON CONFLICT (source_id) DO NOTHING
            """,
            (SOURCE_ABDM_ID,),
        )
        cur.execute(
            f"""
            INSERT INTO {g}.ingestion_batches (
                batch_id, source_id, tenant_id, source_version,
                snomed_edition, snomed_release_version, pipeline_run_id
            )
            VALUES (%s, %s, NULL, 'abdm_drug_registry_v1_live', 'India Edition', 'live_api', 'abdm_live_writeback')
            ON CONFLICT (batch_id) DO NOTHING
            """,
            (BATCH_ABDM_LIVE_ID, SOURCE_ABDM_ID),
        )

    def _persist_single_item(self, cur: Any, item: dict[str, Any]) -> dict[str, Any] | None:
        g = self.g
        gen_sctid = _parse_sctid(item.get("abdm_generic_sctid"))
        brand_sctid = _parse_sctid(item.get("abdm_brand_sctid"))
        if gen_sctid is None and brand_sctid is None:
            return None

        canon_name = str(item.get("canonical_name") or item.get("presentation_name") or "").strip()
        if not canon_name:
            return None

        # 1. Dose form
        df_id: str | None = None
        dosage_form = str(item.get("dosage_form") or "").strip()
        if dosage_form:
            cur.execute(
                f"SELECT dose_form_id FROM {g}.dose_forms WHERE LOWER(name) = LOWER(%s) LIMIT 1",
                (dosage_form,),
            )
            row = cur.fetchone()
            if row:
                df_id = str(row[0] if isinstance(row, (list, tuple)) else row["dose_form_id"])
            else:
                df_id = str(uuid.uuid5(_NS, f"abdm:live:dose_form:{dosage_form.lower()}"))
                cur.execute(
                    f"""
                    INSERT INTO {g}.dose_forms (dose_form_id, name, source_id, batch_id)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (dose_form_id) DO NOTHING
                    """,
                    (df_id, dosage_form, SOURCE_ABDM_ID, BATCH_ABDM_LIVE_ID),
                )

        # 2. Supplier / Manufacturer party
        supplier_id: str | None = None
        mfr_name = str(item.get("manufacturer_name") or "").strip()
        sup_sctid = _parse_sctid(item.get("abdm_supplier_sctid"))
        if sup_sctid is not None or mfr_name:
            sup_slug = _slug(mfr_name, f"supplier-{sup_sctid or 'live'}")
            supplier_id = str(
                uuid.uuid5(_NS, f"abdm:supplier:{sup_sctid}" if sup_sctid is not None else f"abdm:supplier_slug:{sup_slug}")
            )
            cur.execute(
                f"""
                INSERT INTO {g}.parties (
                    party_id, abdm_supplier_sctid, party_name, normalized_slug, source_id, batch_id
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (normalized_slug) DO UPDATE SET
                    abdm_supplier_sctid = COALESCE(EXCLUDED.abdm_supplier_sctid, {g}.parties.abdm_supplier_sctid)
                RETURNING party_id
                """,
                (supplier_id, sup_sctid, mfr_name or f"Supplier {sup_sctid}", sup_slug, SOURCE_ABDM_ID, BATCH_ABDM_LIVE_ID),
            )
            row = cur.fetchone()
            if row:
                supplier_id = str(row[0] if isinstance(row, (list, tuple)) else row["party_id"])

        # 3. Clinical drug (fallback synthetic generic key only if brand-only response has no generic SCTID)
        cd_id: str | None = None
        raw_ings = [ing for ing in (item.get("ingredients") or []) if isinstance(ing, dict) and (ing.get("ingredient_name") or ing.get("snomed_sctid"))]
        salts = item.get("salt_composition_display")
        indication = str(item.get("indication") or "").strip() or None
        contraindication = str(item.get("contraindication") or "").strip() or None

        if gen_sctid is not None:
            cd_id = str(uuid.uuid5(_NS, f"abdm:generic:{gen_sctid}"))
            cur.execute(
                f"""
                INSERT INTO {g}.clinical_drugs (
                    clinical_drug_id, abdm_generic_sctid, canonical_name, salt_composition_display,
                    snomed_edition, snomed_release_version, snomed_is_active,
                    ingredient_count, dose_form_id, release_characteristic,
                    indication, contraindication, source_id, batch_id
                )
                VALUES (%s, %s, %s, %s, 'India Edition', 'live_api', %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (abdm_generic_sctid) DO UPDATE SET
                    canonical_name = COALESCE({g}.clinical_drugs.canonical_name, EXCLUDED.canonical_name),
                    salt_composition_display = COALESCE({g}.clinical_drugs.salt_composition_display, EXCLUDED.salt_composition_display),
                    dose_form_id = COALESCE({g}.clinical_drugs.dose_form_id, EXCLUDED.dose_form_id),
                    indication = COALESCE({g}.clinical_drugs.indication, EXCLUDED.indication),
                    contraindication = COALESCE({g}.clinical_drugs.contraindication, EXCLUDED.contraindication)
                RETURNING clinical_drug_id
                """,
                (
                    cd_id,
                    gen_sctid,
                    canon_name,
                    salts,
                    bool(item.get("trust_summary", {}).get("snomed_active", True))
                    if item.get("trust_summary", {}).get("snomed_active") is not None
                    else True,
                    len(raw_ings),
                    df_id,
                    item.get("release_characteristic"),
                    indication,
                    contraindication,
                    SOURCE_ABDM_ID,
                    BATCH_ABDM_LIVE_ID,
                ),
            )
            row = cur.fetchone()
            if row:
                cd_id = str(row[0] if isinstance(row, (list, tuple)) else row["clinical_drug_id"])
        else:
            cd_id = str(uuid.uuid5(_NS, f"abdm:live:clinical_drug:brand:{brand_sctid}"))
            cur.execute(
                f"""
                INSERT INTO {g}.clinical_drugs (
                    clinical_drug_id, abdm_generic_sctid, canonical_name, salt_composition_display,
                    ingredient_count, dose_form_id, release_characteristic,
                    indication, contraindication, source_id, batch_id
                )
                VALUES (%s, NULL, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (clinical_drug_id) DO NOTHING
                """,
                (
                    cd_id,
                    canon_name,
                    salts,
                    len(raw_ings),
                    df_id,
                    item.get("release_characteristic"),
                    indication,
                    contraindication,
                    SOURCE_ABDM_ID,
                    BATCH_ABDM_LIVE_ID,
                ),
            )

        # 4. Ingredients + clinical_drug_ingredients
        for idx, ing in enumerate(raw_ings, start=1):
            sub_sctid = _parse_sctid(ing.get("snomed_sctid"))
            iname = str(ing.get("ingredient_name") or f"Substance {sub_sctid}").strip()
            islug = _slug(iname, f"substance-{sub_sctid or idx}")
            ing_id = str(uuid.uuid5(_NS, f"abdm:substance:{sub_sctid}" if sub_sctid is not None else f"abdm:substance_slug:{islug}"))
            if sub_sctid is not None:
                cur.execute(
                    f"""
                    INSERT INTO {g}.ingredients (
                        ingredient_id, snomed_sctid, ingredient_name, ingredient_slug,
                        snomed_edition, snomed_release_version, snomed_is_active, source_id, batch_id
                    )
                    VALUES (%s, %s, %s, %s, 'India Edition', 'live_api', TRUE, %s, %s)
                    ON CONFLICT (snomed_sctid) DO UPDATE SET
                        ingredient_name = {g}.ingredients.ingredient_name
                    RETURNING ingredient_id
                    """,
                    (ing_id, sub_sctid, iname, islug, SOURCE_ABDM_ID, BATCH_ABDM_LIVE_ID),
                )
            else:
                cur.execute(
                    f"""
                    INSERT INTO {g}.ingredients (
                        ingredient_id, snomed_sctid, ingredient_name, ingredient_slug, source_id, batch_id
                    )
                    VALUES (%s, NULL, %s, %s, %s, %s)
                    ON CONFLICT (ingredient_slug) DO UPDATE SET
                        ingredient_name = {g}.ingredients.ingredient_name
                    RETURNING ingredient_id
                    """,
                    (ing_id, iname, islug, SOURCE_ABDM_ID, BATCH_ABDM_LIVE_ID),
                )
            row = cur.fetchone()
            if row:
                ing_id = str(row[0] if isinstance(row, (list, tuple)) else row["ingredient_id"])

            cur.execute(
                f"""
                INSERT INTO {g}.clinical_drug_ingredients (
                    clinical_drug_id, ingredient_id, ingredient_order, ingredient_name, source_id, batch_id
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (clinical_drug_id, ingredient_id) DO NOTHING
                """,
                (cd_id, ing_id, idx, iname, SOURCE_ABDM_ID, BATCH_ABDM_LIVE_ID),
            )

        # 5. Routes
        for rname in item.get("routes") or []:
            r_clean = str(rname or "").strip()
            if not r_clean:
                continue
            cur.execute(
                f"SELECT route_id FROM {g}.routes_of_administration WHERE LOWER(name) = LOWER(%s) LIMIT 1",
                (r_clean,),
            )
            r_row = cur.fetchone()
            if r_row:
                route_id = str(r_row[0] if isinstance(r_row, (list, tuple)) else r_row["route_id"])
            else:
                route_id = str(uuid.uuid5(_NS, f"abdm:live:route:{r_clean.lower()}"))
                cur.execute(
                    f"""
                    INSERT INTO {g}.routes_of_administration (route_id, name, source_id, batch_id)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (route_id) DO NOTHING
                    """,
                    (route_id, r_clean, SOURCE_ABDM_ID, BATCH_ABDM_LIVE_ID),
                )
            cur.execute(
                f"""
                INSERT INTO {g}.clinical_drug_routes (clinical_drug_id, route_id, source_id, batch_id)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (clinical_drug_id, route_id) DO NOTHING
                """,
                (cd_id, route_id, SOURCE_ABDM_ID, BATCH_ABDM_LIVE_ID),
            )

        # 6. Clinical drug uses / warnings from ABDM indication & contraIndication
        if indication:
            ind_hash = _sha256_row({"use": indication.lower()})
            cur.execute(
                f"""
                INSERT INTO {g}.clinical_drug_uses (
                    clinical_drug_id, use_order, use_text, content_hash, source_id, batch_id
                )
                VALUES (%s, 1, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                """,
                (cd_id, indication, ind_hash, SOURCE_ABDM_ID, BATCH_ABDM_LIVE_ID),
            )
        if contraindication:
            warn_hash = _sha256_row({"warning": contraindication.lower()})
            cur.execute(
                f"""
                INSERT INTO {g}.clinical_drug_warnings (
                    clinical_drug_id, warning_order, warning_text, content_hash, source_id, batch_id
                )
                VALUES (%s, 1, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                """,
                (cd_id, contraindication, warn_hash, SOURCE_ABDM_ID, BATCH_ABDM_LIVE_ID),
            )

        # 7. Branded drug & presentation
        bd_id: str | None = None
        brand_name = str(item.get("brand_drug_name") or "").strip()
        if brand_sctid is not None:
            bd_id = str(uuid.uuid5(_NS, f"abdm:brand:{brand_sctid}"))
            cur.execute(
                f"""
                INSERT INTO {g}.branded_drugs (
                    branded_drug_id, abdm_brand_sctid, clinical_drug_id, supplier_id,
                    brand_drug_name, license_status, source_id, batch_id
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (abdm_brand_sctid) DO UPDATE SET
                    clinical_drug_id = COALESCE({g}.branded_drugs.clinical_drug_id, EXCLUDED.clinical_drug_id),
                    supplier_id = COALESCE({g}.branded_drugs.supplier_id, EXCLUDED.supplier_id),
                    license_status = COALESCE({g}.branded_drugs.license_status, EXCLUDED.license_status)
                RETURNING branded_drug_id
                """,
                (
                    bd_id,
                    brand_sctid,
                    cd_id,
                    supplier_id,
                    brand_name or canon_name,
                    item.get("license_status"),
                    SOURCE_ABDM_ID,
                    BATCH_ABDM_LIVE_ID,
                ),
            )
            row = cur.fetchone()
            if row:
                bd_id = str(row[0] if isinstance(row, (list, tuple)) else row["branded_drug_id"])

        pres_name = str(item.get("presentation_name") or brand_name or canon_name).strip()
        pres_id = str(
            uuid.uuid5(_NS, f"abdm:presentation:{brand_sctid}" if brand_sctid is not None else f"abdm:presentation:generic:{gen_sctid}")
        )
        cur.execute(
            f"""
            INSERT INTO {g}.presentations (
                presentation_id, clinical_drug_id, branded_drug_id, manufacturer_id,
                presentation_name, prescription_required, source_id, batch_id
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (presentation_id) DO NOTHING
            """,
            (
                pres_id,
                cd_id,
                bd_id,
                supplier_id,
                pres_name,
                item.get("prescription_required"),
                SOURCE_ABDM_ID,
                BATCH_ABDM_LIVE_ID,
            ),
        )

        # 8. Provenance source record & canonical crosswalk
        ext_id = str(brand_sctid or gen_sctid)
        entity_scope = "presentation"
        smr_id = str(uuid.uuid5(_NS, f"smr:abdm:live:{entity_scope}:{ext_id}"))
        cw_id = str(uuid.uuid5(_NS, f"cw:abdm:live:{entity_scope}:{ext_id}"))
        raw_hash = _sha256_row({"generic_sctid": gen_sctid, "brand_sctid": brand_sctid, "name": pres_name})
        ver_status = "auto_approved" if self.auto_approve else "pending_review"

        cur.execute(
            f"""
            INSERT INTO {g}.source_medicine_records (
                source_record_uuid, tenant_id, source_id, external_record_id,
                entity_scope, batch_id, source_version, raw_hash
            )
            VALUES (%s, NULL, %s, %s, %s, %s, 'abdm_drug_registry_v1_live', %s)
            ON CONFLICT (source_record_uuid) DO NOTHING
            """,
            (smr_id, SOURCE_ABDM_ID, ext_id, entity_scope, BATCH_ABDM_LIVE_ID, raw_hash),
        )
        cur.execute(
            f"""
            INSERT INTO {g}.canonical_crosswalk (
                crosswalk_id, source_record_uuid, tenant_id, source_id,
                entity_type, presentation_id, match_method, confidence_score,
                verification_status, batch_id, row_hash
            )
            VALUES (%s, %s, NULL, %s, 'presentation', %s, 'built_in_sctid', 1.0000, %s, %s, %s)
            ON CONFLICT (crosswalk_id) DO NOTHING
            """,
            (cw_id, smr_id, SOURCE_ABDM_ID, pres_id, ver_status, BATCH_ABDM_LIVE_ID, raw_hash),
        )

        updated = dict(item)
        updated["presentation_id"] = pres_id
        updated["clinical_drug_id"] = cd_id
        updated["branded_drug_id"] = bd_id
        updated["persisted_to_gold"] = True
        updated["persisted_verification_status"] = ver_status
        return updated

    def persist_items(self, items: Sequence[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
        """Persist ABDM live records cleanly in a transaction; never fail caller on DB error."""
        raw_items = [dict(i) for i in items if isinstance(i, dict)]
        if not raw_items or not self.enabled:
            return raw_items, 0

        persisted_count = 0
        out: list[dict[str, Any]] = []
        try:
            with self._connection() as conn:
                with conn.cursor() as cur:
                    self._ensure_abdm_source_and_batch(cur)
                    for item in raw_items:
                        saved = self._persist_single_item(cur, item)
                        if saved is not None:
                            persisted_count += 1
                            out.append(saved)
                        else:
                            out.append(item)
                conn.commit()
            return out, persisted_count
        except Exception as exc:
            logger.warning("ABDM live Gold v2 write-back skipped safely: %s", exc)
            return raw_items, 0
