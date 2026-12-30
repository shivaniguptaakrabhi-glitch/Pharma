"""SNOMED CT concept mapping (via self-hosted Snowstorm), name normalization, and equivalent-medicine linking."""

from __future__ import annotations

import os
import re
from typing import Any, Callable, Sequence
import uuid

_WS_RE = re.compile(r"\s+")
_NS = uuid.UUID("7f4c9a12-8b3d-4e56-9a01-2b3c4d5e6f78")

_SALT_FORM_SUFFIXES: tuple[str, ...] = (
    "hydrochloride",
    "hcl",
    "sodium",
    "potassium",
    "calcium",
    "magnesium",
    "trihydrate",
    "dihydrate",
    "monohydrate",
    "anhydrous",
    "maleate",
    "tartrate",
    "fumarate",
    "succinate",
    "mesylate",
    "besylate",
    "tosylate",
    "citrate",
    "sulfate",
    "sulphate",
    "phosphate",
    "acetate",
    "propionate",
    "butyrate",
    "valerate",
    "bromide",
    "chloride",
)

_DOSAGE_FORM_CANONICAL: dict[str, str] = {
    "tab": "oral tablet",
    "tabs": "oral tablet",
    "tablet": "oral tablet",
    "tablets": "oral tablet",
    "oral tablet": "oral tablet",
    "cap": "oral capsule",
    "caps": "oral capsule",
    "capsule": "oral capsule",
    "capsules": "oral capsule",
    "oral capsule": "oral capsule",
    "syr": "oral syrup",
    "syrup": "oral syrup",
    "oral syrup": "oral syrup",
    "susp": "oral suspension",
    "suspension": "oral suspension",
    "oral suspension": "oral suspension",
    "inj": "injection",
    "injection": "injection",
    "solution for infusion": "solution for infusion",
    "drops": "oral drops",
    "cream": "cream",
    "ointment": "ointment",
    "gel": "gel",
}


_INORGANIC_CATIONS: frozenset[str] = frozenset({
    "sodium",
    "potassium",
    "calcium",
    "magnesium",
    "zinc",
    "iron",
    "ferrous",
    "ferric",
    "lithium",
    "barium",
    "aluminum",
    "aluminium",
    "silver",
    "copper",
    "ammonium",
})


def strip_salt_suffixes(name: str) -> str:
    """Strip common pharmaceutical salt/ester/hydrate suffixes without altering inorganic salts."""
    tokens = _WS_RE.sub(" ", (name or "").strip().lower()).split(" ")
    if len(tokens) >= 2 and tokens[0] in _INORGANIC_CATIONS:
        return " ".join(tokens).strip()
    while len(tokens) > 1 and tokens[-1] in _SALT_FORM_SUFFIXES:
        tokens.pop()
    return " ".join(tokens).strip()


def normalize_ingredient_name(name: str | None, *, strip_salt_form: bool = False) -> str | None:
    """Normalize whitespace and optionally strip salt/ester/hydrate suffixes."""
    cleaned = _WS_RE.sub(" ", (name or "").strip())
    if not cleaned:
        return None
    return strip_salt_suffixes(cleaned) if strip_salt_form else cleaned


def canonical_ingredient_slug(name: str | None) -> str | None:
    """Return URL-safe slug for an ingredient name."""
    norm = normalize_ingredient_name(name)
    if not norm:
        return None
    return re.sub(r"[^a-z0-9]+", "-", norm.lower()).strip("-") or None


def normalize_dosage_form_name(dosage_form: str | None) -> str:
    """Normalize dosage-form strings (e.g. 'Tablet' / 'tab' -> 'oral tablet')."""
    cleaned = _WS_RE.sub(" ", (dosage_form or "").strip().lower())
    return _DOSAGE_FORM_CANONICAL.get(cleaned, cleaned)


def normalize_medicine_name(name: str | None) -> str:
    """Normalize spacing and unit boundaries (650mg -> 650 mg) in medicine names."""
    if not name:
        return ""
    s = _WS_RE.sub(" ", str(name).strip())
    s = re.sub(r"(\d)(mg|mcg|g|ml|iu|%)\b", r"\1 \2", s, flags=re.I)
    return _WS_RE.sub(" ", s).strip()


def _extract_term_text(val: Any) -> str:
    if isinstance(val, dict):
        return str(val.get("term") or "").strip().lower()
    return str(val or "").strip().lower()


def lookup_snomed_substance(
    term: str,
    *,
    snowstorm_client: Any,
    abdm_ing_by_sctid: dict[int, str] | None = None,
    review_candidates_out: list[dict[str, Any]] | None = None,
) -> int | None:
    """Query self-hosted SNOMED CT (Snowstorm) for an active substance concept ID.

    Requires an exact preferred-term or full-name (FSN) match. Active Snowstorm
    candidates that do not match PT/FSN are never auto-accepted; when
    ``review_candidates_out`` is provided, they are recorded for human review.
    """
    cleaned = _WS_RE.sub(" ", (term or "").strip())
    if not cleaned or snowstorm_client is None:
        return None

    try:
        res = snowstorm_client.search_concepts(cleaned, limit=5)
    except Exception:
        return None

    raw_items = res.get("items") if isinstance(res, dict) else getattr(res, "items", None)
    items = [it for it in (raw_items or []) if it.get("active", True)]
    cand_l = cleaned.lower()
    hits: list[int] = []
    missed_candidates: list[dict[str, Any]] = []

    for it in items:
        cid = str(it.get("concept_id") or it.get("conceptId") or "")
        if not cid.isdigit():
            continue
        sctid = int(cid)
        if abdm_ing_by_sctid is not None and sctid not in abdm_ing_by_sctid:
            continue
        pt = _extract_term_text(it.get("preferred_term") or it.get("pt"))
        fsn_full = _extract_term_text(it.get("fsn"))
        fsn_base = fsn_full.split("(")[0].strip()
        if (pt and pt == cand_l) or (fsn_full and fsn_full == cand_l) or (fsn_base and fsn_base == cand_l):
            hits.append(sctid)
        else:
            missed_candidates.append(
                {
                    "term": cleaned,
                    "candidate_sctid": sctid,
                    "preferred_term": pt or None,
                    "fsn": fsn_full or None,
                    "reason": "synonym_or_non_exact_match_needs_review",
                }
            )

    if len(hits) == 1:
        return hits[0]

    if review_candidates_out is not None and missed_candidates:
        review_candidates_out.extend(missed_candidates)
    return None


_RATIO_UNIT_RE = re.compile(r"^\s*([a-zA-Z%µμ]+)\s*/\s*(\d+(?:\.\d+)?)?\s*([a-zA-Z]+)\s*$")


def _format_num(val: Any) -> str:
    try:
        return f"{float(val):.4f}".rstrip("0").rstrip(".")
    except (TypeError, ValueError):
        return ""


def build_equivalent_medicine_signature(
    ingredients: Sequence[dict[str, Any]],
    dosage_form: str | None = None,
    *,
    snomed_by_name: dict[str, int] | None = None,
) -> tuple[tuple[tuple[str, str, str, str, str], ...], str]:
    """Build an order-independent canonical signature for linking equivalent medicines across sources."""
    parts: list[tuple[str, str, str, str, str]] = []
    for ing in ingredients:
        if not isinstance(ing, dict):
            continue
        raw_name = str(ing.get("ingredient_name") or "").strip()
        sctid = ing.get("snomed_sctid")
        if sctid is None and raw_name and snomed_by_name:
            sctid = snomed_by_name.get(raw_name.lower())
        ident = f"sctid:{int(sctid)}" if sctid is not None else f"slug:{canonical_ingredient_slug(raw_name) or ''}"

        denom_val = ing.get("denominator_value")
        denom_unit = str(ing.get("denominator_unit") or "").strip().lower()

        raw_unit = str(ing.get("normalized_unit") or ing.get("strength_unit") or "").strip().lower()
        if not denom_unit and raw_unit:
            rm = _RATIO_UNIT_RE.match(raw_unit)
            if rm:
                raw_unit = rm.group(1).strip().lower()
                denom_val = rm.group(2) if rm.group(2) is not None else (denom_val if denom_val is not None else 1)
                denom_unit = rm.group(3).strip().lower()

        if denom_unit:
            val = ing.get("normalized_value") if ing.get("normalized_value") is not None else ing.get("strength_value")
            unit = raw_unit
            if denom_val is None:
                denom_val = 1
        else:
            val = ing.get("strength_mg")
            if val is not None:
                unit = "mg"
            else:
                unit = raw_unit
                val = ing.get("normalized_value") if ing.get("normalized_value") is not None else ing.get("strength_value")

        val_str = _format_num(val) if val is not None else ""
        denom_val_str = _format_num(denom_val) if (denom_unit and denom_val is not None) else ""
        parts.append((ident, val_str, unit if val_str else "", denom_val_str, denom_unit if denom_val_str else ""))

    parts.sort()
    return tuple(parts), normalize_dosage_form_name(dosage_form)


def are_equivalent_medicines(
    med_a: dict[str, Any],
    med_b: dict[str, Any],
    *,
    snomed_by_name: dict[str, int] | None = None,
) -> tuple[bool, str, float]:
    """Check whether two normalized medicine payloads represent the same clinical drug equivalent."""
    sig_a = build_equivalent_medicine_signature(
        med_a.get("ingredients") or [], med_a.get("dosage_form"), snomed_by_name=snomed_by_name
    )
    sig_b = build_equivalent_medicine_signature(
        med_b.get("ingredients") or [], med_b.get("dosage_form"), snomed_by_name=snomed_by_name
    )
    if not sig_a[0] or not sig_b[0]:
        return False, "missing_ingredients", 0.0
    if any(not val_str or not unit for _, val_str, unit, _, _ in sig_a[0]) or any(
        not val_str or not unit for _, val_str, unit, _, _ in sig_b[0]
    ):
        return False, "not enough information", 0.0
    if sig_a == sig_b:
        return True, "snomed_composition_match", 1.0
    if sig_a[0] == sig_b[0] and (not sig_a[1] or not sig_b[1]):
        return True, "snomed_composition_form_unspecified", 0.9
    return False, "mismatch", 0.0


def audit_snomed_substance_aliases(
    target_conn: Any,
    *,
    snowstorm_client: Any | None = None,
    purge: bool = False,
) -> list[dict[str, Any]]:
    """Inspect cached ingredient synonym/preferred-term rows in ``gold.entity_aliases``.

    Flags rows whose ``alias_text`` does not match the linked ingredient's
    canonical name (or fails strict ``lookup_snomed_substance`` verification when
    ``snowstorm_client`` is provided). When ``purge=True``, deletes those stale
    or erroneous rows and commits.
    """
    flagged: list[dict[str, Any]] = []
    with target_conn.cursor() as cur:
        cur.execute(
            """
            SELECT ea.alias_id, LOWER(ea.alias_text), i.snomed_sctid, LOWER(COALESCE(i.canonical_name, ''))
            FROM gold.entity_aliases ea
            JOIN gold.ingredients i ON i.ingredient_id = ea.ingredient_id
            WHERE ea.ingredient_id IS NOT NULL
              AND ea.alias_kind IN ('synonym', 'preferred_term')
              AND i.snomed_sctid IS NOT NULL
            """
        )
        rows = cur.fetchall()

    for alias_id, alias_l, sctid, canon_l in rows:
        if not alias_l or sctid is None:
            continue
        sctid_int = int(sctid)
        if snowstorm_client is not None:
            verified = lookup_snomed_substance(alias_l, snowstorm_client=snowstorm_client)
            is_valid = verified == sctid_int
        else:
            is_valid = alias_l == canon_l
        if not is_valid:
            flagged.append(
                {
                    "alias_id": str(alias_id),
                    "alias_text": alias_l,
                    "snomed_sctid": sctid_int,
                    "canonical_name": canon_l,
                }
            )

    if purge and flagged:
        ids = [r["alias_id"] for r in flagged]
        with target_conn.cursor() as cur:
            cur.execute("DELETE FROM gold.entity_aliases WHERE alias_id = ANY(%s)", (ids,))
        target_conn.commit()
    return flagged


def resolve_snomed_substance_aliases(
    target_conn: Any,
    unmatched_names: list[str],
    abdm_ing_by_sctid: dict[int, str],
    *,
    source_abdm_id: str,
    batch_abdm_id: str | None = None,
    executemany_fn: Callable[[Any, str, list[tuple[Any, ...]], str], None] | None = None,
    review_candidates_out: list[dict[str, Any]] | None = None,
) -> dict[str, int]:
    """Resolve unmatched ingredient names via self-hosted Snowstorm SNOMED CT and cache in gold.entity_aliases."""
    resolved: dict[str, int] = {}
    if not unmatched_names or not abdm_ing_by_sctid:
        return resolved

    with target_conn.cursor() as cur:
        cur.execute(
            """
            SELECT LOWER(ea.alias_text), i.snomed_sctid, LOWER(COALESCE(i.canonical_name, ''))
            FROM gold.entity_aliases ea
            JOIN gold.ingredients i ON i.ingredient_id = ea.ingredient_id
            WHERE ea.ingredient_id IS NOT NULL
              AND ea.alias_kind IN ('synonym', 'preferred_term')
              AND i.snomed_sctid IS NOT NULL
            """
        )
        cached_rows = cur.fetchall()
        for row in cached_rows:
            alias_l, sctid = row[0], row[1]
            canon_l = row[2] if len(row) > 2 else ""
            if alias_l and int(sctid) in abdm_ing_by_sctid:
                # Only trust cached alias rows that exactly match canonical_name;
                # non-exact cached synonyms are re-verified below if Snowstorm is enabled.
                if not canon_l or alias_l == canon_l:
                    resolved[alias_l] = int(sctid)

    still_missing = sorted({n.strip() for n in unmatched_names if n and n.strip().lower() not in resolved})
    if not still_missing or os.getenv("SNOWSTORM_ENABLED", "").strip().lower() not in {"1", "true", "yes"}:
        return resolved

    try:
        from pharma_core.cache import RedisCacheManager
        from pharma_core.context import load_core_config
        from pharma_core.snowstorm_client import SnowstormClient
    except ImportError:
        return resolved

    cfg = load_core_config(os.environ)
    if not cfg.snowstorm_enabled:
        return resolved

    client = SnowstormClient(cfg, RedisCacheManager(None))
    alias_rows: list[tuple[str, str, str, int]] = []
    for term in still_missing:
        sctid = lookup_snomed_substance(
            term,
            snowstorm_client=client,
            abdm_ing_by_sctid=abdm_ing_by_sctid,
            review_candidates_out=review_candidates_out,
        )
        if sctid is not None:
            term_l = term.lower()
            resolved[term_l] = sctid
            ea_uid = str(uuid.uuid5(_NS, f"ea:snomed_syn:{term_l}:{sctid}"))
            alias_rows.append((ea_uid, abdm_ing_by_sctid[sctid], term_l, sctid))

    if alias_rows:
        use_batch_id = batch_abdm_id
        if not use_batch_id:
            with target_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT batch_id
                    FROM gold.ingestion_batches
                    WHERE source_id = %s
                    ORDER BY created_at DESC
                    LIMIT 1
                    """,
                    (source_abdm_id,),
                )
                row = cur.fetchone()
                use_batch_id = str(row[0]) if row and row[0] else None

        if use_batch_id:
            sql = """
                INSERT INTO gold.entity_aliases (
                    alias_id, alias_text, alias_kind, ingredient_id, source_id, batch_id
                )
                VALUES (%s, %s, 'synonym', %s, %s, %s)
                ON CONFLICT (alias_id) DO NOTHING
            """
            params = [
                (ea_uid, term_l, ing_uid, source_abdm_id, use_batch_id)
                for ea_uid, ing_uid, term_l, _ in alias_rows
            ]
            with target_conn.cursor() as cur:
                if executemany_fn is not None:
                    executemany_fn(cur, sql, params, "onemg.snomed_substance_aliases")
                else:
                    cur.executemany(sql, params)
            target_conn.commit()
    return resolved
