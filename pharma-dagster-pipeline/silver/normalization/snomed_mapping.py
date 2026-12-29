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


def strip_salt_suffixes(name: str) -> str:
    """Strip common pharmaceutical salt/ester/hydrate suffixes from an ingredient name."""
    tokens = _WS_RE.sub(" ", (name or "").strip().lower()).split(" ")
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


def lookup_snomed_substance(
    term: str,
    *,
    snowstorm_client: Any,
    abdm_ing_by_sctid: dict[int, str] | None = None,
) -> int | None:
    """Query self-hosted SNOMED CT (Snowstorm) for an active substance concept ID."""
    cleaned = _WS_RE.sub(" ", (term or "").strip())
    if not cleaned or snowstorm_client is None:
        return None

    for candidate in dict.fromkeys([cleaned, strip_salt_suffixes(cleaned)]):
        if not candidate:
            continue
        try:
            res = snowstorm_client.search_concepts(candidate, semantic_tag="substance", limit=5)
        except Exception:
            continue
        items = [it for it in (res.get("items") or []) if it.get("active", True)]
        cand_l = candidate.lower()
        hits = [
            it
            for it in items
            if str(it.get("conceptId") or "").isdigit()
            and (abdm_ing_by_sctid is None or int(it["conceptId"]) in abdm_ing_by_sctid)
            and (
                len(items) == 1
                or (it.get("pt") or "").strip().lower() == cand_l
                or (it.get("fsn") or "").split("(")[0].strip().lower() == cand_l
            )
        ]
        if len(hits) == 1:
            return int(hits[0]["conceptId"])
        if len(items) == 1 and str(items[0].get("conceptId") or "").isdigit():
            sctid = int(items[0]["conceptId"])
            if abdm_ing_by_sctid is None or sctid in abdm_ing_by_sctid:
                return sctid
    return None


def build_equivalent_medicine_signature(
    ingredients: Sequence[dict[str, Any]],
    dosage_form: str | None = None,
    *,
    snomed_by_name: dict[str, int] | None = None,
) -> tuple[tuple[tuple[str, str, str], ...], str]:
    """Build an order-independent canonical signature for linking equivalent medicines across sources."""
    parts: list[tuple[str, str, str]] = []
    for ing in ingredients:
        if not isinstance(ing, dict):
            continue
        raw_name = str(ing.get("ingredient_name") or "").strip()
        sctid = ing.get("snomed_sctid")
        if sctid is None and raw_name and snomed_by_name:
            sctid = snomed_by_name.get(raw_name.lower()) or snomed_by_name.get(strip_salt_suffixes(raw_name))
        ident = f"sctid:{int(sctid)}" if sctid is not None else f"slug:{canonical_ingredient_slug(raw_name) or ''}"

        val = ing.get("strength_mg")
        unit = "mg" if val is not None else str(ing.get("normalized_unit") or ing.get("strength_unit") or "").strip().lower()
        if val is None:
            val = ing.get("normalized_value") if ing.get("normalized_value") is not None else ing.get("strength_value")
        val_str = f"{float(val):.4f}".rstrip("0").rstrip(".") if val is not None else ""
        parts.append((ident, val_str, unit))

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
    if sig_a == sig_b:
        return True, "snomed_composition_match", 1.0
    if sig_a[0] == sig_b[0] and (not sig_a[1] or not sig_b[1]):
        return True, "snomed_composition_form_unspecified", 0.9
    return False, "mismatch", 0.0


def resolve_snomed_substance_aliases(
    target_conn: Any,
    unmatched_names: list[str],
    abdm_ing_by_sctid: dict[int, str],
    *,
    source_abdm_id: str,
    executemany_fn: Callable[[Any, str, list[tuple[Any, ...]], str], None] | None = None,
) -> dict[str, int]:
    """Resolve unmatched ingredient names via self-hosted Snowstorm SNOMED CT and cache in gold.entity_aliases."""
    resolved: dict[str, int] = {}
    if not unmatched_names or not abdm_ing_by_sctid:
        return resolved

    with target_conn.cursor() as cur:
        cur.execute(
            """
            SELECT LOWER(ea.alias_text), i.snomed_sctid
            FROM gold.entity_aliases ea
            JOIN gold.ingredients i ON i.ingredient_id = ea.ingredient_id
            WHERE ea.alias_type = 'snomed_substance_synonym'
              AND i.snomed_sctid IS NOT NULL
            """
        )
        for alias_l, sctid in cur.fetchall():
            if alias_l and int(sctid) in abdm_ing_by_sctid:
                resolved[alias_l] = int(sctid)

    still_missing = sorted({n.strip() for n in unmatched_names if n and n.strip().lower() not in resolved})
    if not still_missing or os.getenv("SNOWSTORM_ENABLED", "").strip().lower() not in {"1", "true", "yes"}:
        return resolved

    try:
        from pharma_core.context import load_core_config
        from pharma_core.snowstorm_client import SnowstormClient
    except ImportError:
        return resolved

    cfg = load_core_config(os.environ)
    if not cfg.snowstorm_enabled:
        return resolved

    client = SnowstormClient(cfg)
    alias_rows: list[tuple[str, str, str, int]] = []
    try:
        for term in still_missing:
            sctid = lookup_snomed_substance(
                term, snowstorm_client=client, abdm_ing_by_sctid=abdm_ing_by_sctid
            )
            if sctid is not None:
                term_l = term.lower()
                resolved[term_l] = sctid
                ea_uid = str(uuid.uuid5(_NS, f"ea:snomed_syn:{term_l}:{sctid}"))
                alias_rows.append((ea_uid, abdm_ing_by_sctid[sctid], term_l, sctid))
    finally:
        client.close()

    if alias_rows:
        sql = """
            INSERT INTO gold.entity_aliases (
                alias_id, entity_scope, ingredient_id, alias_text, alias_type, source_id, confidence_score
            )
            VALUES (%s, 'ingredient', %s, %s, 'snomed_substance_synonym', %s, 1.0000)
            ON CONFLICT DO NOTHING
        """
        params = [(ea_uid, ing_uid, term_l, source_abdm_id) for ea_uid, ing_uid, term_l, _ in alias_rows]
        with target_conn.cursor() as cur:
            if executemany_fn is not None:
                executemany_fn(cur, sql, params, "onemg.snomed_substance_aliases")
            else:
                cur.executemany(sql, params)
        target_conn.commit()
    return resolved
