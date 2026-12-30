"""Live PostgreSQL 16 rolled-back verification of all Intelligence Core modules."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import os
from pathlib import Path
import re
from typing import Any, Sequence
import uuid

from dotenv import dotenv_values
import psycopg
from psycopg.rows import dict_row
import pytest

from pharma_core.cache import RedisCacheManager
from pharma_core.context import RequestContext, load_core_config
from pharma_core.engine import MedicineIntelligenceEngine
from pharma_core.repository import GoldV2Repository
from tests.fakes import FakeRedis

V2_MIGRATIONS_DIR = Path(__file__).resolve().parents[2] / "pharma-dagster-pipeline" / "gold" / "migrations" / "v2"
PHARMA_ENV_PATH = Path(__file__).resolve().parents[2] / "pharma-dagster-pipeline" / ".env"

TENANT_A = str(uuid.uuid4())
TENANT_B = str(uuid.uuid4())
USER_A = "dr.asha@hosp-alpha.org"
USER_B = "dr.vikram@hosp-beta.org"
TEST_SCHEMA = "gold_intel_core_live_test"


def _resolve_dsn() -> str | None:
    if os.environ.get("TEST_POSTGRES_DSN"):
        return os.environ["TEST_POSTGRES_DSN"]
    if os.environ.get("DATABASE_URL"):
        return os.environ["DATABASE_URL"]
    if PHARMA_ENV_PATH.exists():
        vals = dotenv_values(PHARMA_ENV_PATH)
        if vals.get("DATABASE_URL"):
            return str(vals["DATABASE_URL"])
    return None


def _render_sql(raw_sql: str, schema_name: str) -> str:
    rendered = re.sub(r"\bCREATE SCHEMA IF NOT EXISTS gold\b", f"CREATE SCHEMA IF NOT EXISTS {schema_name}", raw_sql)
    rendered = re.sub(r"schemaname\s*=\s*'gold'", f"schemaname = '{schema_name}'", rendered)
    rendered = re.sub(r"\bgold\.", f"{schema_name}.", rendered)
    return rendered


class RolledBackQueryable:
    def __init__(self, conn: psycopg.Connection[Any]) -> None:
        self._conn = conn

    def query(
        self,
        sql: str,
        params: Sequence[Any] = (),
        *,
        tenant_id: str | None = None,
        user_subject: str | None = None,
    ) -> list[dict[str, Any]]:
        with self._conn.transaction():
            with self._conn.cursor(row_factory=dict_row) as cur:
                cur.execute("SET LOCAL ROLE app_reader")
                if tenant_id is not None or user_subject is not None:
                    cur.execute(
                        "SELECT set_config('app.current_tenant_id', %s, true), "
                        "set_config('app.current_user_subject', %s, true)",
                        (tenant_id or "", user_subject or ""),
                    )
                cur.execute(sql, tuple(params) if params else None)
                if cur.description is None:
                    return []
                return list(cur.fetchall())


def test_live_postgres_core_search_sources_candidates_nomenclature_and_regimen() -> None:
    dsn = _resolve_dsn()
    if not dsn:
        pytest.fail("No TEST_POSTGRES_DSN or DATABASE_URL configured.")

    with psycopg.connect(dsn, autocommit=False) as conn:
        try:
            with conn.cursor() as cur:
                cur.execute("CREATE EXTENSION IF NOT EXISTS pgcrypto")
                for sql_file in sorted(V2_MIGRATIONS_DIR.glob("*.sql")):
                    cur.execute(_render_sql(sql_file.read_text(encoding="utf-8"), TEST_SCHEMA))

                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.tenants (tenant_id, tenant_code, tenant_name, status)
                    VALUES (%s::uuid, 'hosp_a', 'Hospital Alpha', 'active'),
                           (%s::uuid, 'hosp_b', 'Hospital Beta', 'active')
                    """,
                    (TENANT_A, TENANT_B),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.tenant_settings (tenant_id, api_freshness_ttl_hours, candidate_matching_policy, show_unverified_crosswalks)
                    VALUES (%s::uuid, 12, 'same_ingredients', FALSE),
                           (%s::uuid, 24, 'strict_clinical_drug', FALSE)
                    """,
                    (TENANT_A, TENANT_B),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.tenant_memberships (tenant_id, user_subject, role, allowed_classifications, is_active)
                    VALUES (%s::uuid, %s, 'reader', ARRAY['public_catalog','commercial_licensed'], TRUE),
                           (%s::uuid, %s, 'reader', ARRAY['public_catalog'], TRUE)
                    """,
                    (TENANT_A, USER_A, TENANT_B, USER_B),
                )

                src_abdm = str(uuid.uuid4())
                src_1mg = str(uuid.uuid4())
                batch_abdm = str(uuid.uuid4())
                batch_1mg = str(uuid.uuid4())
                rec_1mg = str(uuid.uuid4())
                future_exp = datetime.now(timezone.utc) + timedelta(days=7)

                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.sources (source_id, source_code, source_name, source_type, visibility_scope, trust_priority, is_active)
                    VALUES (%s::uuid, 'abdm', 'ABDM', 'national_registry', 'global', 10, TRUE),
                           (%s::uuid, 'tata_1mg', 'Tata 1mg', 'commercial_catalog', 'global', 20, TRUE)
                    """,
                    (src_abdm, src_1mg),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.source_policies (source_id, commercial_display_allowed, clinical_display_allowed, license_expires_at)
                    VALUES (%s::uuid, FALSE, TRUE, %s), (%s::uuid, TRUE, TRUE, %s)
                    """,
                    (src_abdm, future_exp, src_1mg, future_exp),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.tenant_source_entitlements (tenant_id, source_id, is_allowed, allowed_classifications, expires_at)
                    VALUES (%s::uuid, %s::uuid, TRUE, ARRAY['public_catalog'], %s),
                           (%s::uuid, %s::uuid, TRUE, ARRAY['public_catalog','commercial_licensed'], %s),
                           (%s::uuid, %s::uuid, TRUE, ARRAY['public_catalog'], %s)
                    """,
                    (TENANT_A, src_abdm, future_exp, TENANT_A, src_1mg, future_exp, TENANT_B, src_abdm, future_exp),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.ingestion_batches (batch_id, source_id, source_version)
                    VALUES (%s::uuid, %s::uuid, 'abdm-v2'), (%s::uuid, %s::uuid, '1mg-v2')
                    """,
                    (batch_abdm, src_abdm, batch_1mg, src_1mg),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.source_medicine_records (source_record_uuid, source_id, external_record_id, entity_scope, batch_id, raw_hash)
                    VALUES (%s::uuid, %s::uuid, '1mg-dolo-650', 'offer', %s::uuid, 'h-dolo')
                    """,
                    (rec_1mg, src_1mg, batch_1mg),
                )

                dose_tab = str(uuid.uuid4())
                dose_syp = str(uuid.uuid4())
                ing_pcm = str(uuid.uuid4())
                ing_ibu = str(uuid.uuid4())
                cd_pcm_650_tab = str(uuid.uuid4())
                cd_pcm_500_tab = str(uuid.uuid4())
                cd_pcm_syp = str(uuid.uuid4())
                cd_combo = str(uuid.uuid4())
                party_id = str(uuid.uuid4())
                brand_dolo = str(uuid.uuid4())
                pres_dolo_650 = str(uuid.uuid4())
                pres_crocin_650 = str(uuid.uuid4())
                pres_pcm_500 = str(uuid.uuid4())
                pres_pcm_syp = str(uuid.uuid4())
                pres_combo = str(uuid.uuid4())

                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.dose_forms (dose_form_id, snomed_sctid, name, source_id, batch_id)
                    VALUES (%s::uuid, 385055001, 'Tablet', %s::uuid, %s::uuid),
                           (%s::uuid, 385024007, 'Syrup', %s::uuid, %s::uuid)
                    """,
                    (dose_tab, src_abdm, batch_abdm, dose_syp, src_abdm, batch_abdm),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.ingredients (ingredient_id, snomed_sctid, ingredient_name, ingredient_slug, source_id, batch_id)
                    VALUES (%s::uuid, 387517004, 'Paracetamol', 'paracetamol', %s::uuid, %s::uuid),
                           (%s::uuid, 387207008, 'Ibuprofen', 'ibuprofen', %s::uuid, %s::uuid)
                    """,
                    (ing_pcm, src_abdm, batch_abdm, ing_ibu, src_abdm, batch_abdm),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.clinical_drugs (
                        clinical_drug_id, abdm_generic_sctid, canonical_name, salt_composition_display,
                        dose_form_id, ingredient_count, source_id, batch_id
                    ) VALUES
                        (%s::uuid, 372665008000000001, 'Paracetamol 650 mg Tablet', 'Paracetamol (650mg)', %s::uuid, 1, %s::uuid, %s::uuid),
                        (%s::uuid, 372665008000000002, 'Paracetamol 500 mg Tablet', 'Paracetamol (500mg)', %s::uuid, 1, %s::uuid, %s::uuid),
                        (%s::uuid, 372665008000000003, 'Paracetamol 250 mg Syrup', 'Paracetamol (250mg/5ml)', %s::uuid, 1, %s::uuid, %s::uuid),
                        (%s::uuid, NULL, 'Ibuprofen 400mg + Paracetamol 325mg Tablet', 'Ibuprofen (400mg) + Paracetamol (325mg)', %s::uuid, 2, %s::uuid, %s::uuid)
                    """,
                    (
                        cd_pcm_650_tab, dose_tab, src_abdm, batch_abdm,
                        cd_pcm_500_tab, dose_tab, src_abdm, batch_abdm,
                        cd_pcm_syp, dose_syp, src_abdm, batch_abdm,
                        cd_combo, dose_tab, src_1mg, batch_1mg,
                    ),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.clinical_drug_ingredients (
                        clinical_drug_id, ingredient_id, ingredient_order, ingredient_name,
                        strength_raw, strength_value, strength_unit, strength_mg, source_id, batch_id
                    ) VALUES
                        (%s::uuid, %s::uuid, 1, 'Paracetamol', '650 mg', 650, 'mg', 650, %s::uuid, %s::uuid),
                        (%s::uuid, %s::uuid, 1, 'Paracetamol', '500 mg', 500, 'mg', 500, %s::uuid, %s::uuid),
                        (%s::uuid, %s::uuid, 1, 'Paracetamol', '250 mg', 250, 'mg', 250, %s::uuid, %s::uuid),
                        (%s::uuid, %s::uuid, 1, 'Ibuprofen', '400 mg', 400, 'mg', 400, %s::uuid, %s::uuid),
                        (%s::uuid, %s::uuid, 2, 'Paracetamol', '325 mg', 325, 'mg', 325, %s::uuid, %s::uuid)
                    """,
                    (
                        cd_pcm_650_tab, ing_pcm, src_abdm, batch_abdm,
                        cd_pcm_500_tab, ing_pcm, src_abdm, batch_abdm,
                        cd_pcm_syp, ing_pcm, src_abdm, batch_abdm,
                        cd_combo, ing_ibu, src_1mg, batch_1mg,
                        cd_combo, ing_pcm, src_1mg, batch_1mg,
                    ),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.parties (party_id, party_name, normalized_slug, source_id, batch_id)
                    VALUES (%s::uuid, 'Micro Labs Ltd', 'micro-labs-ltd', %s::uuid, %s::uuid)
                    """,
                    (party_id, src_1mg, batch_1mg),
                )
                brand_family_dolo = str(uuid.uuid4())
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.brand_families (brand_family_id, abdm_product_sctid, family_name, source_id, batch_id)
                    VALUES (%s::uuid, 777000111222, 'Dolo Family', %s::uuid, %s::uuid)
                    """,
                    (brand_family_dolo, src_1mg, batch_1mg),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.branded_drugs (branded_drug_id, clinical_drug_id, brand_family_id, brand_drug_name, supplier_id, source_id, batch_id)
                    VALUES (%s::uuid, %s::uuid, %s::uuid, 'Dolo 650', %s::uuid, %s::uuid, %s::uuid)
                    """,
                    (brand_dolo, cd_pcm_650_tab, brand_family_dolo, party_id, src_1mg, batch_1mg),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.presentations (
                        presentation_id, clinical_drug_id, branded_drug_id, presentation_name,
                        pack_quantity, pack_unit, packaging_type, gtin_ean, manufacturer_id, source_id, batch_id
                    ) VALUES
                        (%s::uuid, %s::uuid, %s::uuid, 'Dolo 650 Tablet', 15, 'tablets', 'strip', '08901234567893', %s::uuid, %s::uuid, %s::uuid),
                        (%s::uuid, %s::uuid, NULL, 'Crocin 650 Advance Tablet', 15, 'tablets', 'strip', NULL, %s::uuid, %s::uuid, %s::uuid),
                        (%s::uuid, %s::uuid, NULL, 'Paracetamol 500 Generic Tablet', 10, 'tablets', 'strip', NULL, %s::uuid, %s::uuid, %s::uuid),
                        (%s::uuid, %s::uuid, NULL, 'Paracetamol Paediatric Syrup', 60, 'ml', 'bottle', NULL, %s::uuid, %s::uuid, %s::uuid),
                        (%s::uuid, %s::uuid, NULL, 'Combiflam Tablet', 20, 'tablets', 'strip', NULL, %s::uuid, %s::uuid, %s::uuid)
                    """,
                    (
                        pres_dolo_650, cd_pcm_650_tab, brand_dolo, party_id, src_1mg, batch_1mg,
                        pres_crocin_650, cd_pcm_650_tab, party_id, src_abdm, batch_abdm,
                        pres_pcm_500, cd_pcm_500_tab, party_id, src_abdm, batch_abdm,
                        pres_pcm_syp, cd_pcm_syp, party_id, src_abdm, batch_abdm,
                        pres_combo, cd_combo, party_id, src_1mg, batch_1mg,
                    ),
                )
                route_oral = str(uuid.uuid4())
                pres_dolo_10 = str(uuid.uuid4())
                pres_dolo_merged = str(uuid.uuid4())
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.routes_of_administration (route_id, snomed_sctid, name, source_id, batch_id)
                    VALUES (%s::uuid, 26643006, 'Oral', %s::uuid, %s::uuid)
                    """,
                    (route_oral, src_abdm, batch_abdm),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.clinical_drug_routes (clinical_drug_id, route_id, source_id, batch_id)
                    VALUES (%s::uuid, %s::uuid, %s::uuid, %s::uuid)
                    """,
                    (cd_pcm_650_tab, route_oral, src_abdm, batch_abdm),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.presentations (
                        presentation_id, clinical_drug_id, branded_drug_id, presentation_name,
                        pack_quantity, pack_unit, packaging_type, manufacturer_id, source_id, batch_id, status, merged_into_id
                    ) VALUES
                        (%s::uuid, %s::uuid, %s::uuid, 'Dolo 650 (10 Tablets)', 10, 'tablets', 'strip', %s::uuid, %s::uuid, %s::uuid, 'active', NULL),
                        (%s::uuid, %s::uuid, %s::uuid, 'Dolo 650 Legacy Merged', 15, 'tablets', 'blister', %s::uuid, %s::uuid, %s::uuid, 'merged', %s::uuid)
                    """,
                    (
                        pres_dolo_10, cd_pcm_650_tab, brand_dolo, party_id, src_1mg, batch_1mg,
                        pres_dolo_merged, cd_pcm_650_tab, brand_dolo, party_id, src_1mg, batch_1mg, pres_dolo_650,
                    ),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.source_offers (
                        presentation_id, source_id, batch_id, source_record_uuid,
                        legacy_medicine_id, source_title, mrp, price_per_unit, availability_status, fresh_until,
                        content_hash, row_hash
                    ) VALUES (
                        %s::uuid, %s::uuid, %s::uuid, %s::uuid,
                        '1mg-dolo-650', 'Dolo 650 Tablet', 33.00, 2.20, 'in_stock', %s, 'c1', 'r1'
                    )
                    """,
                    (pres_dolo_650, src_1mg, batch_1mg, rec_1mg, future_exp),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.entity_aliases (alias_text, alias_kind, presentation_id, source_id, batch_id)
                    VALUES ('Febrinil 650', 'brand_variant', %s::uuid, %s::uuid, %s::uuid)
                    """,
                    (pres_dolo_650, src_1mg, batch_1mg),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.entity_aliases (alias_text, alias_kind, ingredient_id, source_id, batch_id)
                    VALUES ('Acetaminophen', 'synonym', %s::uuid, %s::uuid, %s::uuid)
                    """,
                    (ing_pcm, src_abdm, batch_abdm),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.ingredient_interactions (
                        ingredient_a_id, ingredient_b_id, severity, effect, advice, source_id, batch_id, content_hash, row_hash
                    ) VALUES (
                        LEAST(%s::uuid, %s::uuid), GREATEST(%s::uuid, %s::uuid),
                        'moderate', 'Monitor gastric & hepatic load when combining', 'Respect max daily dosing',
                        %s::uuid, %s::uuid, 'ch-ii-1', 'rh-ii-1'
                    )
                    """,
                    (ing_pcm, ing_ibu, ing_pcm, ing_ibu, src_abdm, batch_abdm),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.clinical_drug_safety_advice (
                        clinical_drug_id, interaction_type, status, description, source_id, batch_id, is_current, content_hash, row_hash
                    ) VALUES (
                        %s::uuid, 'pregnancy', 'UNSAFE', 'Avoid NSAIDs in third trimester of pregnancy.',
                        %s::uuid, %s::uuid, TRUE, 'ch-sa-1', 'rh-sa-1'
                    )
                    """,
                    (cd_combo, src_1mg, batch_1mg),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.clinical_drug_uses (clinical_drug_id, source_id, batch_id, use_order, use_text, content_hash, row_hash)
                    VALUES (%s::uuid, %s::uuid, %s::uuid, 1, 'Pain relief and fever', 'ch-use-1', 'rh-use-1')
                    """,
                    (cd_pcm_650_tab, src_abdm, batch_abdm),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.clinical_drug_warnings (clinical_drug_id, source_id, batch_id, warning_order, warning_text, content_hash, row_hash)
                    VALUES (%s::uuid, %s::uuid, %s::uuid, 1, 'Do not exceed 4g daily', 'ch-wrn-1', 'rh-wrn-1')
                    """,
                    (cd_pcm_650_tab, src_abdm, batch_abdm),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.clinical_drug_side_effects (clinical_drug_id, source_id, batch_id, side_effect_order, side_effect_text, content_hash, row_hash)
                    VALUES (%s::uuid, %s::uuid, %s::uuid, 1, 'Nausea', 'ch-se-1', 'rh-se-1')
                    """,
                    (cd_pcm_650_tab, src_abdm, batch_abdm),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.clinical_drug_interactions (
                        clinical_drug_id, interacting_ingredient_id, interacting_drug_name, severity,
                        interaction_order, source_id, batch_id, content_hash, row_hash
                    ) VALUES
                        (%s::uuid, NULL, 'Warfarin', 'moderate', 1, %s::uuid, %s::uuid, 'ch-di-1', 'rh-di-1'),
                        (%s::uuid, %s::uuid, 'Propionic Acid Derivative', 'moderate', 2, %s::uuid, %s::uuid, 'ch-di-2', 'rh-di-2')
                    """,
                    (cd_pcm_650_tab, src_abdm, batch_abdm, cd_pcm_650_tab, ing_ibu, src_abdm, batch_abdm),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.clinical_drug_food_interactions (clinical_drug_id, factor, severity, effect, advice, source_id, batch_id, content_hash, row_hash)
                    VALUES (%s::uuid, 'alcohol', 'major', 'Hepatotoxicity risk', 'Avoid alcohol', %s::uuid, %s::uuid, 'ch-fi-1', 'rh-fi-1')
                    """,
                    (cd_pcm_650_tab, src_abdm, batch_abdm),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.presentation_images (presentation_id, image_url, is_primary, image_order, source_id, batch_id)
                    VALUES (%s::uuid, 'https://cdn.example/dolo650.jpg', TRUE, 1, %s::uuid, %s::uuid)
                    """,
                    (pres_dolo_650, src_1mg, batch_1mg),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.hospital_formulary (
                        formulary_id, tenant_id, local_drug_code, local_name,
                        clinical_drug_id, presentation_id, formulary_status, is_active, row_hash
                    ) VALUES
                        ('aaaaaaaa-0000-0000-0000-000000000001'::uuid, %s::uuid, 'HOSP-CRO-650', 'Ward Crocin 650', %s::uuid, %s::uuid, 'active', TRUE, 'rh-hf-1'),
                        ('aaaaaaaa-0000-0000-0000-000000000002'::uuid, %s::uuid, 'HOSP-UNMAPPED-9', 'Custom Hospital IV Mix', NULL, NULL, 'active', TRUE, 'rh-hf-2')
                    """,
                    (TENANT_A, cd_pcm_650_tab, pres_crocin_650, TENANT_A),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.hospital_aliases (tenant_id, formulary_id, alias_text)
                    VALUES (%s::uuid, 'aaaaaaaa-0000-0000-0000-000000000001'::uuid, 'Fever Tab Ward-A')
                    """,
                    (TENANT_A,),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.hospital_aliases (tenant_id, presentation_id, alias_text)
                    VALUES (%s::uuid, %s::uuid, 'Internal Alias XYZ')
                    """,
                    (TENANT_A, pres_dolo_650),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.ingredient_safety_advice (
                        ingredient_id, safety_type, status, description, source_id, batch_id, content_hash, row_hash
                    ) VALUES (%s::uuid, 'lactation', 'CONSULT_DOCTOR', 'Monitor infant when breastfeeding.', %s::uuid, %s::uuid, 'ch-isa-1', 'rh-isa-1')
                    """,
                    (ing_ibu, src_abdm, batch_abdm),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.hospital_pricing_stock (
                        tenant_id, formulary_id, mrp, procurement_cost, stock_qty, availability_status, row_hash
                    ) VALUES (
                        %s::uuid, 'aaaaaaaa-0000-0000-0000-000000000001'::uuid, 28.50, 18.00, 4, 'low_stock', 'rh-hps-1'
                    )
                    """,
                    (TENANT_A,),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.audit_events (
                        event_category, tenant_id, source_id, batch_id, actor_id, entity_type, entity_id, action
                    ) VALUES ('admin', %s::uuid, %s::uuid, %s::uuid, %s, 'hospital_formulary', 'aaaaaaaa-0000-0000-0000-000000000001'::uuid, 'seed_formulary')
                    """,
                    (TENANT_A, src_abdm, batch_abdm, USER_A),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.canonical_crosswalk (
                        source_record_uuid, source_id, entity_type, presentation_id,
                        match_method, confidence_score, verification_status, mapping_validity_status, batch_id, row_hash
                    ) VALUES (
                        %s::uuid, %s::uuid, 'presentation', %s::uuid,
                        'intelligence_layer', 0.8700, 'pending_review', 'current', %s::uuid, 'rh-cw-1'
                    )
                    """,
                    (rec_1mg, src_1mg, pres_dolo_650, batch_1mg),
                )

            cfg = load_core_config({"GOLD_SCHEMA": TEST_SCHEMA})
            repo = GoldV2Repository(RolledBackQueryable(conn), gold_schema=TEST_SCHEMA)
            engine = MedicineIntelligenceEngine(repo, RedisCacheManager(FakeRedis()), config=cfg)

            ctx_a = RequestContext(tenant_id=TENANT_A, user_subject=USER_A, role="reader", scopes=("pharma:read",))
            ctx_b = RequestContext(tenant_id=TENANT_B, user_subject=USER_B, role="reader", scopes=("pharma:read",))

            # 1. Alias + fuzzy typo search (exact alias ranks #1 above same-brand 650 sibling; alias without strength matches strictly)
            alias_res, _ = engine.search_medicines(ctx_a, q="Febrinil 650")
            assert alias_res["items"][0]["presentation_id"] == pres_dolo_650
            assert alias_res["items"][0]["match_reason"] == "entity_alias"
            alias_strict, _ = engine.search_medicines(ctx_a, q="Febrinil")
            assert [x["presentation_id"] for x in alias_strict["items"]] == [pres_dolo_650]
            assert alias_res["items"][0]["match_reason"] == "entity_alias"

            # 2. Selective database scopes: hospital-only vs abdm vs combo
            hosp_only, _ = engine.search_medicines(ctx_a, q="650", sources=["hospital"])
            assert [x["presentation_id"] for x in hosp_only["items"]] == [pres_crocin_650]

            hosp_for_b, _ = engine.search_medicines(ctx_b, q="650", sources=["hospital"])
            assert hosp_for_b["items"] == []

            # 3. Tiered candidates policy: Hospital A has 'same_ingredients' -> gets equivalents (Crocin formulary first + Dolo 10 pack), strength alt, AND form variant!
            cands_a, _ = engine.find_candidates(ctx_a, identifier=pres_dolo_650)
            assert [x["presentation_id"] for x in cands_a["items"]] == [pres_crocin_650, pres_dolo_10]
            assert cands_a["items"][0]["in_hospital_formulary"] is True
            assert [x["presentation_id"] for x in cands_a["alternatives"]] == [pres_pcm_500]
            assert [x["presentation_id"] for x in cands_a["form_variants"]] == [pres_pcm_syp]

            # Hospital B has 'strict_clinical_drug' -> NO strength/form variants mixed in
            cands_b, _ = engine.find_candidates(ctx_b, identifier=pres_dolo_650)
            assert cands_b["alternatives"] == []
            assert cands_b["form_variants"] == []

            # 4. Multi-ingredient composition search (exact combo match for Ibuprofen 400 + Paracetamol 325)
            comp, _ = engine.search_medicines_by_composition(
                ctx_a,
                ingredients=[
                    {"identifier": "ibuprofen", "strength_mg": 400},
                    {"identifier": "paracetamol", "strength_mg": 325},
                ],
                exact_match=True,
            )
            assert [x["presentation_id"] for x in comp["items"]] == [pres_combo]

            # 5. Nomenclature mapping for Dolo 650 (linked directly to ABDM SCTID)
            nom, _ = engine.map_nomenclature(ctx_a, identifier=pres_dolo_650)
            assert nom["mapping_status"] == "crosswalk_linked"
            assert nom["clinical_drug"]["abdm_generic_sctid"] == "372665008000000001"

            # 6. Multi-drug Clinical Rules: Dolo 650 + Combiflam -> duplicate Paracetamol (975 mg!) + ingredient DDI + typed FK drug DDI + pregnancy UNSAFE!
            regimen, _ = engine.check_regimen_safety(
                ctx_a,
                presentation_ids=[pres_dolo_650, pres_combo],
                patient_flags=["pregnancy"],
            )
            assert regimen["overall_risk_level"] == "high"
            assert len(regimen["duplicate_ingredients"]) == 1
            assert regimen["duplicate_ingredients"][0]["ingredient_name"] == "Paracetamol"
            assert Decimal(regimen["duplicate_ingredients"][0]["combined_strength_mg"]) == Decimal("975")
            assert len(regimen["ingredient_interactions"]) == 1
            assert any(d["match_basis"] == "typed_foreign_key" for d in regimen["matched_regimen_drug_interactions"])
            assert regimen["safety_alerts"][0]["status"] == "UNSAFE"
            assert regimen["safety_alerts"][0]["matched_patient_flag"] is True

            # 7. pg_trgm fuzzy typo search ("Paracetmol" missing 'a')
            fuzzy, _ = engine.search_medicines(ctx_a, q="Paracetmol")
            assert len(fuzzy["items"]) >= 1

            # 8. Tenant-scoped hospital_aliases search isolated from Tenant B
            h_alias_a, _ = engine.search_medicines(ctx_a, q="Fever Tab Ward-A", sources=["hospital"])
            assert [x["presentation_id"] for x in h_alias_a["items"]] == [pres_crocin_650]
            h_alias_b, _ = engine.search_medicines(ctx_b, q="Fever Tab Ward-A", sources=["hospital"])
            assert h_alias_b["items"] == []

            # 9. Combined sources=['abdm', 'tata_1mg'] + cursor pagination (limit=2)
            page1, _ = engine.search_medicines(ctx_a, sources=["abdm", "tata_1mg"], limit=2)
            assert len(page1["items"]) == 2
            assert page1["has_more"] is True
            assert page1["next_cursor"] is not None
            page2, _ = engine.search_medicines(ctx_a, sources=["abdm", "tata_1mg"], limit=2, cursor=page1["next_cursor"])
            assert len(page2["items"]) == 2
            p1_ids = {x["presentation_id"] for x in page1["items"]}
            p2_ids = {x["presentation_id"] for x in page2["items"]}
            assert p1_ids.isdisjoint(p2_ids)

            # 10. All child endpoints, parties, updated-since, batch, stats
            for kind in ("ingredients", "uses", "warnings", "side_effects", "food_interactions", "images"):
                c_res, _ = engine.get_medicine_children(ctx_a, child_kind=kind, identifier=pres_dolo_650)
                assert len(c_res["items"]) == 1, f"Expected 1 item for child_kind={kind}"
            ddi_res, _ = engine.get_medicine_children(ctx_a, child_kind="drug_interactions", identifier=pres_dolo_650)
            assert len(ddi_res["items"]) == 2
            safety_res, _ = engine.get_medicine_children(ctx_a, child_kind="safety", identifier=pres_combo)
            assert len(safety_res["items"]) == 1

            upd, _ = engine.list_updated_medicines(ctx_a, since="2020-01-01T00:00:00Z")
            assert len(upd["items"]) >= 5
            bat, _ = engine.batch_get_medicines(ctx_a, presentation_ids=[pres_dolo_650], legacy_medicine_ids=[])
            assert len(bat["items"]) == 1
            parties, _ = engine.list_parties(ctx_a, q="Micro Labs")
            assert parties["items"][0]["party_name"] == "Micro Labs Ltd"
            by_party, _ = engine.medicines_by_party(ctx_a, party_name="Micro", sources=["tata_1mg"])
            assert any(x["presentation_id"] == pres_dolo_650 for x in by_party["items"])
            hf_res, _ = engine.list_hospital_formulary(ctx_a, q="Ward")
            assert len(hf_res["items"]) == 1

            # 11. show_unverified_crosswalks=FALSE hides 'pending_review' crosswalk
            assert nom["verified_crosswalks"] == []

            # 12. Edge cases: SQL wildcard escaping ('%%%'), multi-word token-AND search ('Ibuprofen Tablet')
            pct_res, _ = engine.search_medicines(ctx_a, q="%%%")
            assert pct_res["items"] == []  # % does NOT act as wildcard!

            multi_tok, _ = engine.search_medicines(ctx_a, q="Ibuprofen Tablet")
            assert any(x["presentation_id"] == pres_combo for x in multi_tok["items"])

            # 13. Complete Phase 2 features: merged_into_id redirect, GTIN scan, ingredient entity_alias,
            #     presentation hospital_alias, unmapped hospital_formulary, routes, PACK_VARIANT_OF + BRAND_OF, sources & metrics
            merged_det, _ = engine.get_medicine_profile(ctx_a, identifier=pres_dolo_merged)
            assert merged_det["presentation_id"] == pres_dolo_650
            assert merged_det["redirected_from_merged_id"] == pres_dolo_merged
            assert merged_det["entity_type"] == "BRANDED_PRODUCT"
            assert [r["route_name"] for r in merged_det["routes"]] == ["Oral"]
            assert len(merged_det["sources"]) == 1

            gtin_search, _ = engine.search_medicines(ctx_a, q="08901234567893")
            assert [x["presentation_id"] for x in gtin_search["items"]] == [pres_dolo_650]
            assert gtin_search["items"][0]["match_reason"] == "exact_gtin"
            gtin_det, _ = engine.get_medicine_profile(ctx_a, identifier="08901234567893")
            assert gtin_det["presentation_id"] == pres_dolo_650

            ing_alias_res, _ = engine.search_medicines(ctx_a, q="Acetaminophen")
            assert any(x["presentation_id"] == pres_dolo_650 for x in ing_alias_res["items"])

            pres_hosp_alias, _ = engine.search_medicines(ctx_a, q="Internal Alias XYZ")
            assert [x["presentation_id"] for x in pres_hosp_alias["items"]] == [pres_dolo_650]

            local_only_a, _ = engine.search_medicines(ctx_a, q="Custom Hospital IV", sources=["hospital"])
            assert len(local_only_a["items"]) == 1
            assert local_only_a["items"][0]["hospital_local_drug_code"] == "HOSP-UNMAPPED-9"
            assert local_only_a["items"][0]["match_reason"] == "hospital_local_formulary"
            local_only_b, _ = engine.search_medicines(ctx_b, q="Custom Hospital IV", sources=["hospital"])
            assert local_only_b["items"] == []

            rels, _ = engine.get_medicine_relationships(ctx_a, identifier=pres_dolo_650)
            rel_types = {e["type"] for e in rels["items"]}
            assert {"BRAND_OF", "PACK_VARIANT_OF", "SAME_CLINICAL_COMPOSITION", "STRENGTH_VARIANT_OF", "DOSAGE_FORM_VARIANT_OF"} <= rel_types
            pack_only, _ = engine.get_medicine_relationships(ctx_a, identifier=pres_dolo_650, relationship_types=["PACK_VARIANT_OF"])
            assert [e["target_id"] for e in pack_only["items"]] == [pres_dolo_10]

            src_bundle, _ = engine.get_medicine_sources(ctx_a, identifier=pres_dolo_650)
            assert len(src_bundle["offers"]) == 1
            assert len(src_bundle["crosswalks"]) == 1

            snap = engine.get_metrics(ctx_a)
            assert snap["requests_total"] > 0
            assert snap["zero_result_searches"] >= 1
            assert "medicines:relationships" in snap["by_operation"]

            # 14. Extended Production Clinical / Prescribing / Terminology / Hospital Ops / Audit APIs
            ac, _ = engine.autocomplete_medicines(ctx_a, q="650", limit=5)
            assert len(ac["items"]) >= 1
            assert ac["items"][0]["in_hospital_formulary"] is True  # Hospital stocked item prioritized first

            cd_list, _ = engine.list_clinical_drugs(ctx_a, q="Paracetamol", route="Oral")
            assert len(cd_list["items"]) == 1
            assert cd_list["items"][0]["clinical_drug_id"] == cd_pcm_650_tab

            cd_prof, _ = engine.get_clinical_drug_profile(ctx_a, identifier="372665008000000001")
            assert cd_prof["clinical_drug_id"] == cd_pcm_650_tab
            assert [r["route_name"] for r in cd_prof["routes"]] == ["Oral"]
            assert len(cd_prof["presentations"]) >= 2

            cd_pres, _ = engine.get_clinical_drug_presentations(ctx_a, identifier=cd_pcm_650_tab)
            assert len(cd_pres["items"]) >= 2

            subs, _ = engine.get_medicine_substitutes(ctx_a, identifier=pres_dolo_650)
            assert subs["same_clinical_composition"][0]["presentation_id"] == pres_crocin_650
            b_subs, _ = engine.batch_medicine_substitutes(ctx_a, identifiers=[pres_dolo_650, "missing-id"])
            assert b_subs["items"][0]["found"] is True
            assert b_subs["items"][1]["found"] is False

            rx_chk, _ = engine.check_prescription(
                ctx_a,
                current_presentation_ids=[pres_dolo_650],
                proposed_presentation_ids=[pres_combo],
                patient_flags=["pregnancy", "lactation"],
                allergy_ingredients=["ibuprofen"],
            )
            assert rx_chk["overall_risk_level"] == "contraindicated"
            assert len(rx_chk["allergy_alerts"]) == 1
            assert rx_chk["duplicate_ingredients"][0]["involves_proposed"] is True
            assert rx_chk["ingredient_safety_alerts"][0]["evidence_scope"] == "ingredient_level"

            ing_det, _ = engine.get_ingredient_profile(ctx_a, identifier="ibuprofen")
            assert ing_det["ingredient_id"] == ing_ibu
            assert len(ing_det["safety_advice"]) == 1

            forms, _ = engine.list_dose_forms(ctx_a, q="Tab")
            assert any(f["name"] == "Tablet" for f in forms["items"])
            routes_ref, _ = engine.list_routes(ctx_a, q="Oral")
            assert routes_ref["items"][0]["name"] == "Oral"
            fams, _ = engine.list_brand_families(ctx_a, q="Dolo")
            assert fams["items"][0]["family_name"] == "Dolo Family"
            fam_meds, _ = engine.get_brand_family_medicines(ctx_a, identifier="Dolo Family")
            assert len(fam_meds["items"]) >= 2

            sct, _ = engine.lookup_snomed_concept(ctx_a, sctid="387517004")
            assert sct["found"] is True
            assert sct["matches"][0]["entity_type"] == "ingredient"

            cwq, _ = engine.list_crosswalks(ctx_a, verification_status="pending_review")
            assert len(cwq["items"]) == 1

            hf_det, _ = engine.get_hospital_formulary_detail(ctx_a, formulary_id="HOSP-CRO-650")
            assert hf_det["local_drug_code"] == "HOSP-CRO-650"
            alerts, _ = engine.list_hospital_stock_alerts(ctx_a, statuses=["low_stock"])
            assert [a["local_drug_code"] for a in alerts["items"]] == ["HOSP-CRO-650"]
            h_als, _ = engine.list_hospital_aliases(ctx_a, q="Fever")
            assert len(h_als["items"]) == 1
            srcs, _ = engine.list_sources(ctx_a)
            assert {s["source_code"] for s in srcs["items"]} >= {"abdm", "tata_1mg"}
            h_set, _ = engine.get_hospital_settings(ctx_a)
            assert h_set["tenant"]["tenant_code"] == "hosp_a"

            ev_a, _ = engine.list_audit_events(ctx_a, event_category="admin")
            assert len(ev_a["items"]) == 1
            ev_b, _ = engine.list_audit_events(ctx_b, event_category="admin")
            assert ev_b["items"] == []  # FORCE RLS hides Tenant A audit events from Tenant B!
        finally:
            conn.rollback()
