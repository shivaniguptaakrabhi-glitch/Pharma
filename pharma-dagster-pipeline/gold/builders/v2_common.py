"""Shared constants, normalization helpers, governance seeding, and matching utilities for Gold v2."""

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
    r"anhydrous|tromethamine|pivoxil|axetil|proxetil|palmitate|"
    r"stearate|propionate|valerate|furoate|dipropionate|ip|bp|usp)\b",
    re.I,
)
_INORGANIC_CATIONS_RE = re.compile(
    r"^(?:sodium|potassium|calcium|magnesium|zinc|iron|ferrous|ferric|lithium|barium|aluminum|aluminium|silver|copper|ammonium)\b",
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
    cleaned = _SLUG_RE.sub(" ", s).strip()
    if _INORGANIC_CATIONS_RE.match(cleaned):
        return cleaned
    stripped = _SALT_SUFFIX_RE.sub(" ", s)
    res = _SLUG_RE.sub(" ", stripped).strip()
    return res or cleaned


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



def _resolve_snomed_substance_aliases(
    target_conn: psycopg.Connection,
    unmatched_names: list[str],
    abdm_ing_by_sctid: dict[int, str],
    *,
    review_candidates_out: list[dict[str, Any]] | None = None,
) -> dict[str, int]:
    """Delegate SNOMED CT substance alias resolution to silver.normalization.snomed_mapping."""
    from silver.normalization.snomed_mapping import resolve_snomed_substance_aliases

    return resolve_snomed_substance_aliases(
        target_conn,
        unmatched_names,
        abdm_ing_by_sctid,
        source_abdm_id=SOURCE_ABDM_ID,
        batch_abdm_id=BATCH_ABDM_ID,
        executemany_fn=_executemany_batched,
        review_candidates_out=review_candidates_out,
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


