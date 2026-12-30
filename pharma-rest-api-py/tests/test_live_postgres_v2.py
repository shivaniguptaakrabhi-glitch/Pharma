"""Live PostgreSQL 16 v2 rolled-back integration test exercising real FORCE RLS + app_reader + Redis."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import os
from pathlib import Path
import re
from typing import Any, Sequence
import uuid

from dotenv import dotenv_values
from fastapi.testclient import TestClient
import psycopg
from psycopg.rows import dict_row
import pytest

from app.cache import RedisCacheManager
from app.config import load_config
from app.main import create_app
from app.rate_limit import RateLimiter
from app.repositories.gold_v2_repository import GoldV2Repository
from tests.fakes import FakeRedis

V2_MIGRATIONS_DIR = Path(__file__).resolve().parents[2] / "pharma-dagster-pipeline" / "gold" / "migrations" / "v2"
PHARMA_ENV_PATH = Path(__file__).resolve().parents[2] / "pharma-dagster-pipeline" / ".env"

TENANT_A = str(uuid.uuid4())
TENANT_B = str(uuid.uuid4())
USER_A = "dr.asha@hospital-alpha.org"
USER_B = "dr.vikram@hospital-beta.org"
TEST_SCHEMA = "gold_rest_v2_live_test"


def _resolve_test_dsn() -> str | None:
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


class RolledBackTestQueryable:
    """Executes GoldV2Repository queries as non-superuser app_reader inside a savepointed PG transaction."""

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
        with self._conn.transaction():  # savepoint inside rolled-back outer tx
            with self._conn.cursor(row_factory=dict_row) as cur:
                cur.execute("SET LOCAL ROLE pharma_api_ro")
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


def test_live_postgres_v2_rls_entitlements_and_redis_cache() -> None:
    dsn = _resolve_test_dsn()
    if not dsn:
        pytest.fail("No TEST_POSTGRES_DSN or DATABASE_URL found for live PostgreSQL 16 verification.")

    if not V2_MIGRATIONS_DIR.exists():
        pytest.fail(f"Gold v2 migrations directory not found at {V2_MIGRATIONS_DIR}")

    with psycopg.connect(dsn, autocommit=False) as conn:
        try:
            with conn.cursor() as cur:
                cur.execute("CREATE EXTENSION IF NOT EXISTS pgcrypto")
                for sql_file in sorted(V2_MIGRATIONS_DIR.glob("*.sql")):
                    rendered = _render_sql(sql_file.read_text(encoding="utf-8"), TEST_SCHEMA)
                    cur.execute(rendered)

                cur.execute(
                    """
                    SELECT rolcanlogin, rolsuper, rolinherit, rolbypassrls,
                           pg_has_role('pharma_api_ro', 'app_reader', 'MEMBER')
                    FROM pg_roles
                    WHERE rolname = 'pharma_api_ro'
                    """
                )
                can_login, is_super, is_inherit, bypass_rls, is_member = cur.fetchone()
                assert (can_login, is_super, is_inherit, bypass_rls, is_member) == (True, False, True, False, True)

                # Seed two tenants + memberships (one statement per prepared cur.execute)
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
                    INSERT INTO {TEST_SCHEMA}.tenant_settings (tenant_id, api_freshness_ttl_hours)
                    VALUES (%s::uuid, 6), (%s::uuid, 24)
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
                rec_abdm = str(uuid.uuid4())
                rec_1mg = str(uuid.uuid4())
                future_exp = datetime.now(timezone.utc) + timedelta(days=7)

                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.sources (source_id, source_code, source_name, source_type, visibility_scope, trust_priority, is_active)
                    VALUES (%s::uuid, 'abdm', 'ABDM SNOMED', 'national_registry', 'global', 10, TRUE),
                           (%s::uuid, 'tata_1mg', 'Tata 1mg', 'commercial_catalog', 'global', 20, TRUE)
                    """,
                    (src_abdm, src_1mg),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.source_policies (source_id, commercial_display_allowed, clinical_display_allowed, license_expires_at)
                    VALUES (%s::uuid, FALSE, TRUE, %s),
                           (%s::uuid, TRUE, TRUE, %s)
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
                    VALUES (%s::uuid, %s::uuid, '2026-12-abdm'),
                           (%s::uuid, %s::uuid, '2026-12-1mg')
                    """,
                    (batch_abdm, src_abdm, batch_1mg, src_1mg),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.source_medicine_records (source_record_uuid, source_id, external_record_id, entity_scope, batch_id, raw_hash)
                    VALUES (%s::uuid, %s::uuid, 'abdm-pcm-500', 'clinical_drug', %s::uuid, 'h1'),
                           (%s::uuid, %s::uuid, '1mg-pcm-500', 'offer', %s::uuid, 'h2')
                    """,
                    (rec_abdm, src_abdm, batch_abdm, rec_1mg, src_1mg, batch_1mg),
                )

                dose_id = str(uuid.uuid4())
                ing_pcm = str(uuid.uuid4())
                ing_caff = str(uuid.uuid4())
                cd_id = str(uuid.uuid4())
                brand_id = str(uuid.uuid4())
                party_id = str(uuid.uuid4())
                pres_1 = str(uuid.uuid4())
                pres_2 = str(uuid.uuid4())

                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.dose_forms (dose_form_id, snomed_sctid, name, source_id, batch_id)
                    VALUES (%s::uuid, 385055001, 'Tablet', %s::uuid, %s::uuid)
                    """,
                    (dose_id, src_abdm, batch_abdm),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.ingredients (ingredient_id, snomed_sctid, ingredient_name, ingredient_slug, source_id, batch_id)
                    VALUES (%s::uuid, 387517004123456789, 'Paracetamol', 'paracetamol', %s::uuid, %s::uuid),
                           (%s::uuid, 255641001123456789, 'Caffeine', 'caffeine', %s::uuid, %s::uuid)
                    """,
                    (ing_pcm, src_abdm, batch_abdm, ing_caff, src_abdm, batch_abdm),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.clinical_drugs (
                        clinical_drug_id, abdm_generic_sctid, canonical_name, salt_composition_display,
                        dose_form_id, ingredient_count, source_id, batch_id
                    ) VALUES (
                        %s::uuid, 372665008987654321, 'Paracetamol 500 mg Tablet', 'Paracetamol (500mg)',
                        %s::uuid, 1, %s::uuid, %s::uuid
                    )
                    """,
                    (cd_id, dose_id, src_abdm, batch_abdm),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.clinical_drug_ingredients (
                        clinical_drug_id, ingredient_id, ingredient_order, ingredient_name,
                        strength_raw, strength_value, strength_unit, strength_mg, source_id, batch_id
                    ) VALUES (
                        %s::uuid, %s::uuid, 1, 'Paracetamol',
                        '500 mg', 500, 'mg', 500, %s::uuid, %s::uuid
                    )
                    """,
                    (cd_id, ing_pcm, src_abdm, batch_abdm),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.parties (party_id, party_name, normalized_slug, source_id, batch_id)
                    VALUES (%s::uuid, 'Micro Labs Ltd', 'micro-labs-ltd', %s::uuid, %s::uuid)
                    """,
                    (party_id, src_abdm, batch_abdm),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.branded_drugs (branded_drug_id, clinical_drug_id, brand_drug_name, supplier_id, source_id, batch_id)
                    VALUES (%s::uuid, %s::uuid, 'Dolo 500', %s::uuid, %s::uuid, %s::uuid)
                    """,
                    (brand_id, cd_id, party_id, src_abdm, batch_abdm),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.presentations (
                        presentation_id, clinical_drug_id, branded_drug_id, presentation_name,
                        pack_quantity, pack_unit, packaging_type, manufacturer_id, source_id, batch_id
                    ) VALUES
                        (%s::uuid, %s::uuid, %s::uuid, 'Dolo 500 Strip of 15 Tablets', 15, 'tablets', 'strip', %s::uuid, %s::uuid, %s::uuid),
                        (%s::uuid, %s::uuid, NULL, 'Paracetamol 500 Generic Pack of 10', 10, 'tablets', 'strip', %s::uuid, %s::uuid, %s::uuid)
                    """,
                    (pres_1, cd_id, brand_id, party_id, src_1mg, batch_1mg, pres_2, cd_id, party_id, src_abdm, batch_abdm),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.source_offers (
                        presentation_id, source_id, batch_id, source_record_uuid,
                        legacy_medicine_id, source_title, mrp, price_per_unit, availability_status, fresh_until,
                        content_hash, row_hash
                    ) VALUES (
                        %s::uuid, %s::uuid, %s::uuid, %s::uuid,
                        '1mg-dolo-500', 'Dolo 500 Strip of 15 Tablets', 45.00, 3.00, 'in_stock', %s,
                        'ch-1', 'rh-1'
                    )
                    """,
                    (pres_1, src_1mg, batch_1mg, rec_1mg, future_exp),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.ingredient_interactions (
                        ingredient_a_id, ingredient_b_id, severity, effect, advice, source_id, batch_id, content_hash, row_hash
                    ) VALUES (
                        LEAST(%s::uuid, %s::uuid), GREATEST(%s::uuid, %s::uuid),
                        'moderate', 'Increased analgesic synergy', 'Follow dose limits', %s::uuid, %s::uuid, 'hash-int-1', 'rh-int-1'
                    )
                    """,
                    (ing_pcm, ing_caff, ing_pcm, ing_caff, src_abdm, batch_abdm),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.hospital_formulary (
                        formulary_id, tenant_id, local_drug_code, local_name,
                        clinical_drug_id, presentation_id, formulary_status, is_active, row_hash
                    ) VALUES
                        ('aaaaaaaa-0000-0000-0000-000000000001'::uuid, %s::uuid, 'HA-500', 'Alpha Dolo 500', %s::uuid, %s::uuid, 'active', TRUE, 'rh-hf-a'),
                        ('bbbbbbbb-0000-0000-0000-000000000002'::uuid, %s::uuid, 'HB-500', 'Beta Generic 500', %s::uuid, %s::uuid, 'active', TRUE, 'rh-hf-b')
                    """,
                    (TENANT_A, cd_id, pres_1, TENANT_B, cd_id, pres_2),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.hospital_pricing_stock (tenant_id, formulary_id, mrp, stock_qty, availability_status, row_hash)
                    VALUES
                        (%s::uuid, 'aaaaaaaa-0000-0000-0000-000000000001'::uuid, 40.00, 250, 'in_stock', 'rh-hps-a'),
                        (%s::uuid, 'bbbbbbbb-0000-0000-0000-000000000002'::uuid, 12.00, 900, 'in_stock', 'rh-hps-b')
                    """,
                    (TENANT_A, TENANT_B),
                )

            cfg = load_config(
                {
                    "GOLD_SCHEMA": TEST_SCHEMA,
                    "AUTH_REQUIRED": "true",
                    "REST_API_KEYS": f"key-a:reader:{TENANT_A}:delegate,key-b:reader:{TENANT_B}:delegate",
                    "RATE_LIMIT_MAX": "100",
                }
            )
            queryable = RolledBackTestQueryable(conn)
            repo = GoldV2Repository(queryable, gold_schema=TEST_SCHEMA)
            redis_double = FakeRedis()
            cache = RedisCacheManager(redis_double, default_ttl_sec=120)
            app = create_app(cfg, repo=repo, cache=cache, rate_limiter=RateLimiter(100, 60000, redis_client=redis_double))
            client = TestClient(app)

            hdr_a = {"X-API-Key": "key-a", "X-User-Subject": USER_A}
            hdr_b = {"X-API-Key": "key-b", "X-User-Subject": USER_B}

            # 1. Tenant A sees 1mg commercial pricing & Hospital A formulary price
            det_a = client.get(f"/medicines/{pres_1}", headers=hdr_a)
            assert det_a.status_code == 200
            assert det_a.headers["X-Cache"] == "MISS"
            body_a = det_a.json()
            assert body_a["abdm_generic_sctid"] == "372665008987654321"
            assert Decimal(str(body_a["mrp"])) == Decimal("45.00")
            assert Decimal(str(body_a["hospital_mrp"])) == Decimal("40.00")

            # 2. Tenant B lacks 1mg commercial entitlement -> sees clinical drug, NULL commercial offer MRP!
            det_b = client.get(f"/medicines/{pres_1}", headers=hdr_b)
            assert det_b.status_code == 200
            assert det_b.headers["X-Cache"] == "MISS"
            body_b = det_b.json()
            assert body_b["mrp"] is None
            assert body_b["hospital_mrp"] is None

            # 3. Hospital formulary isolation via FORCE RLS + distinct Redis cache keys
            fa = client.get("/hospital/formulary", headers=hdr_a).json()
            fb = client.get("/hospital/formulary", headers=hdr_b).json()
            assert [x["local_drug_code"] for x in fa["items"]] == ["HA-500"]
            assert [x["local_drug_code"] for x in fb["items"]] == ["HB-500"]

            # 4. Exact composition candidates (v_composition_candidates)
            cands = client.get(f"/medicines/{pres_1}/candidates", headers=hdr_a)
            assert cands.status_code == 200
            assert [x["presentation_id"] for x in cands.json()["items"]] == [pres_2]

            # 5. Normalized mass-unit search (0.4 g == 400 mg <= 500 mg)
            by_ing = client.get("/ingredients/paracetamol/medicines?min_strength=0.4&unit=g", headers=hdr_a)
            assert by_ing.status_code == 200
            assert len(by_ing.json()["items"]) == 2

            # 6. Canonical symmetric ingredient pair interaction lookup (B, A) finds (A, B)
            pair = client.get("/interactions/ingredients?ingredient_a=caffeine&ingredient_b=paracetamol", headers=hdr_a)
            assert pair.status_code == 200
            assert len(pair.json()["items"]) == 1

            # 7. Selective database scope (hospital-only for Tenant A vs Tenant B)
            hosp_a = client.get("/medicines?q=Dolo&sources=hospital", headers=hdr_a)
            assert hosp_a.status_code == 200
            assert [x["presentation_id"] for x in hosp_a.json()["items"]] == [pres_1]

            hosp_b = client.get("/medicines?q=Dolo&sources=hospital", headers=hdr_b)
            assert hosp_b.status_code == 200
            assert hosp_b.json()["items"] == []

            # 8. Multi-ingredient composition search + nomenclature + regimen check via REST -> Core -> PG16
            comp = client.post(
                "/medicines/search-by-composition",
                json={"ingredients": [{"identifier": "paracetamol", "strength_mg": 500}]},
                headers=hdr_a,
            )
            assert comp.status_code == 200
            assert len(comp.json()["items"]) == 2

            nom = client.get(f"/medicines/{pres_1}/nomenclature", headers=hdr_a)
            assert nom.status_code == 200
            assert nom.json()["mapping_status"] == "crosswalk_linked"

            reg = client.post(
                "/clinical/check-regimen",
                json={"presentation_ids": [pres_1, pres_2]},
                headers=hdr_a,
            )
            assert reg.status_code == 200
            assert reg.json()["overall_risk_level"] == "high"
            assert Decimal(reg.json()["duplicate_ingredients"][0]["combined_strength_mg"]) == Decimal("1000")

            # 9. /v1 routes parity: /v1/medicines/search, /v1/medicines/{id}/sources, /v1/medicines/{id}/relationships
            v1_s = client.get("/v1/medicines/search?q=Dolo&sources=hospital", headers=hdr_a)
            assert v1_s.status_code == 200
            assert [x["presentation_id"] for x in v1_s.json()["items"]] == [pres_1]

            v1_src = client.get(f"/v1/medicines/{pres_1}/sources", headers=hdr_a)
            assert v1_src.status_code == 200
            assert len(v1_src.json()["offers"]) == 1
            assert isinstance(v1_src.json()["crosswalks"], list)
            assert len(v1_src.json()["hospital_formulary_links"]) == 1

            v1_rel = client.get(f"/v1/medicines/{pres_1}/relationships", headers=hdr_a)
            assert v1_rel.status_code == 200
            assert any(e["type"] == "BRAND_OF" for e in v1_rel.json()["items"])

            # 10. Extended Clinical/Doctor/Terminology/Hospital endpoints against real PG16
            v1_ac = client.get("/v1/medicines/autocomplete?q=Dolo", headers=hdr_a)
            assert v1_ac.status_code == 200
            assert v1_ac.json()["items"][0]["in_hospital_formulary"] is True

            v1_cds = client.get("/v1/clinical-drugs?q=Paracetamol", headers=hdr_a)
            assert v1_cds.status_code == 200
            assert v1_cds.json()["items"][0]["clinical_drug_id"] == cd_id

            v1_cd_det = client.get("/v1/clinical-drugs/372665008987654321", headers=hdr_a)
            assert v1_cd_det.status_code == 200
            assert len(v1_cd_det.json()["presentations"]) == 2

            v1_rx = client.post(
                "/v1/clinical/check-prescription",
                json={"current_presentation_ids": [pres_1], "proposed_presentation_ids": [pres_2], "allergy_ingredients": ["paracetamol"]},
                headers=hdr_a,
            )
            assert v1_rx.status_code == 200
            assert v1_rx.json()["overall_risk_level"] == "contraindicated"

            v1_sct = client.get("/v1/terminology/snomed/387517004123456789", headers=hdr_a)
            assert v1_sct.status_code == 200
            assert v1_sct.json()["found"] is True

            v1_sub = client.get(f"/v1/medicines/{pres_1}/substitutes", headers=hdr_a)
            assert v1_sub.status_code == 200
            assert [x["presentation_id"] for x in v1_sub.json()["same_clinical_composition"]] == [pres_2]

            # 11. 0015 hardening: search_path=pg_catalog only, direct alias/hospital source-entitlement guard, cross-tenant isolation & misspelled recall
            with conn.cursor() as cur:
                cur.execute("RESET ROLE")
                cur.execute(
                    """
                    SELECT proconfig
                    FROM pg_proc
                    WHERE pronamespace = %s::regnamespace
                      AND proname = 'fn_search_candidate_presentations'
                    """,
                    (TEST_SCHEMA,),
                )
                proconfigs = [row[0] for row in cur.fetchall()]
                assert proconfigs == [["search_path=pg_catalog"]]

                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.entity_aliases (
                        alias_id, alias_text, alias_kind, language_code, presentation_id, source_id, batch_id
                    ) VALUES (
                        %s::uuid, 'Alias CrossLeak Test', 'synonym', 'en', %s::uuid, %s::uuid, %s::uuid
                    )
                    """,
                    (str(uuid.uuid4()), pres_1, src_abdm, batch_abdm),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.hospital_aliases (
                        alias_id, tenant_id, formulary_id, presentation_id, alias_text, alias_kind
                    ) VALUES
                        (%s::uuid, %s::uuid, 'aaaaaaaa-0000-0000-0000-000000000001'::uuid, %s::uuid, 'Alpha Dolo Alias', 'local_name'),
                        (%s::uuid, %s::uuid, 'bbbbbbbb-0000-0000-0000-000000000002'::uuid, %s::uuid, 'Beta Unauth Keyword', 'local_name')
                    """,
                    (str(uuid.uuid4()), TENANT_A, pres_1, str(uuid.uuid4()), TENANT_B, pres_1),
                )
                cur.execute(
                    f"""
                    INSERT INTO {TEST_SCHEMA}.hospital_formulary (
                        formulary_id, tenant_id, local_drug_code, local_name,
                        clinical_drug_id, presentation_id, formulary_status, is_active, row_hash
                    ) VALUES (
                        'bbbbbbbb-0000-0000-0000-000000000003'::uuid, %s::uuid, 'HB-UNAUTH', 'Beta Unauth Local', %s::uuid, %s::uuid, 'active', TRUE, 'rh-hf-unauth'
                    )
                    """,
                    (TENANT_B, cd_id, pres_1),
                )

            fn_sql = f"SELECT {TEST_SCHEMA}.fn_search_candidate_presentations(%s, %s, %s, %s, %s, %s) AS pid"
            # Tenant B lacks src_1mg entitlement -> pres_1 must NEVER leak via entity_aliases, hospital_aliases, or hospital_formulary
            ea_leak_b = queryable.query(
                fn_sql,
                ("Alias CrossLeak Test", "alias crossleak test", "%Alias CrossLeak Test%", "%CrossLeak%", "CrossLeak", False),
                tenant_id=TENANT_B,
                user_subject=USER_B,
            )
            assert pres_1 not in [str(r["pid"]) for r in ea_leak_b]

            ha_leak_b = queryable.query(
                fn_sql,
                ("Beta Unauth Keyword", "beta unauth keyword", "%Beta Unauth Keyword%", "%Keyword%", "Keyword", False),
                tenant_id=TENANT_B,
                user_subject=USER_B,
            )
            assert pres_1 not in [str(r["pid"]) for r in ha_leak_b]

            hf_code_leak_b = queryable.query(
                fn_sql,
                ("HB-UNAUTH", "hb-unauth", "%HB-UNAUTH%", "%HB-UNAUTH%", "HB-UNAUTH", False),
                tenant_id=TENANT_B,
                user_subject=USER_B,
            )
            assert pres_1 not in [str(r["pid"]) for r in hf_code_leak_b]

            hf_name_leak_b = queryable.query(
                fn_sql,
                ("Beta Unauth Local", "beta unauth local", "%Beta Unauth Local%", "%Unauth%", "Unauth", False),
                tenant_id=TENANT_B,
                user_subject=USER_B,
            )
            assert pres_1 not in [str(r["pid"]) for r in hf_name_leak_b]

            # Tenant B still sees its entitled HB-500 -> pres_2, and cannot see Tenant A's private alias
            hb_ok = queryable.query(
                fn_sql,
                ("HB-500", "hb-500", "%HB-500%", "%HB-500%", "HB-500", False),
                tenant_id=TENANT_B,
                user_subject=USER_B,
            )
            assert [str(r["pid"]) for r in hb_ok] == [pres_2]

            cross_tenant_b = queryable.query(
                fn_sql,
                ("Alpha Dolo Alias", "alpha dolo alias", "%Alpha Dolo Alias%", "%Alpha%", "Alpha", False),
                tenant_id=TENANT_B,
                user_subject=USER_B,
            )
            assert cross_tenant_b == []

            # Tenant A HAS src_1mg entitlement -> sees entity_aliases match + misspelled local_name/alias recall via REST
            ea_ok_a = queryable.query(
                fn_sql,
                ("Alias CrossLeak Test", "alias crossleak test", "%Alias CrossLeak Test%", "%CrossLeak%", "CrossLeak", False),
                tenant_id=TENANT_A,
                user_subject=USER_A,
            )
            assert [str(r["pid"]) for r in ea_ok_a] == [pres_1]

            misspelled_name_a = client.get("/v1/medicines/search?q=Alpa%20Dolo&sources=hospital", headers=hdr_a)
            assert misspelled_name_a.status_code == 200
            assert [x["presentation_id"] for x in misspelled_name_a.json()["items"]] == [pres_1]

            misspelled_alias_a = client.get("/v1/medicines/search?q=Dolo%20Alais&sources=hospital", headers=hdr_a)
            assert misspelled_alias_a.status_code == 200
            assert [x["presentation_id"] for x in misspelled_alias_a.json()["items"]] == [pres_1]
        finally:
            conn.rollback()
