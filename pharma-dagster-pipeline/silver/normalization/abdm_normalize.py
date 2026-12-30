"""Pure Silver-layer normalization & validation for ABDM/CDCI records (Gold v2 contract)."""

from __future__ import annotations

import hashlib
import json
import re
import unicodedata
from decimal import Decimal, InvalidOperation
from typing import Any

from bronze.tata_1mg.extractor import parse_pack
from silver.normalization.normalize import compute_strength_mg, normalize_strength_unit

_WS_RE = re.compile(r"\s+")
_SLUG_RE = re.compile(r"[^a-z0-9]+")
_SCTID_RE = re.compile(r"^\d{6,18}$")
_RELEASE_RE = re.compile(r"\b(DSR|ODT|SR|ER|XR|PR|CR|DR|EC|DT|MD|IR)\b", re.I)
_STRENGTH_TOKEN_RE = re.compile(
    r"(\d[\d,]*(?:\.\d+)?)\s*"
    r"(milligrams?|micrograms?|kilograms?|grams?|milliliters?|millilitres?|liters?|litres?|"
    r"mg|mcg|ug|µg|μg|gm|g|kg|ml|l|iu|%|w/v|w/w|v/v|million\s+spores|billion\s+spores|spores|cfu)\b"
    r"(?:\s*/\s*(\d+(?:\.\d+)?)?\s*(milliliters?|millilitres?|liters?|litres?|milligrams?|grams?|ml|l|g|gm|mg)\b)?",
    re.I,
)


def norm_text(value: Any) -> str | None:
    """NFKC-normalize and collapse whitespace; return None if empty."""
    if value is None:
        return None
    cleaned = _WS_RE.sub(" ", unicodedata.normalize("NFKC", str(value))).strip()
    return cleaned or None


def make_slug(value: str) -> str:
    """Deterministic lowercase URL/lookup slug."""
    return _SLUG_RE.sub("-", unicodedata.normalize("NFKC", value).lower()).strip("-")


def validate_sctid(value: Any) -> int:
    """Validate SNOMED CT / ABDM concept ID (6-18 digits, fits signed BIGINT)."""
    s = str(value).strip() if value is not None else ""
    if not _SCTID_RE.match(s):
        raise ValueError(f"Invalid SCTID: {value!r}")
    num = int(s)
    if num <= 0 or num > 9_223_372_036_854_775_807:
        raise ValueError(f"SCTID out of BIGINT range: {value!r}")
    return num


def extract_release_characteristic(name: str | None) -> str | None:
    """Extract release modifier (SR, ER, DR, DT, DSR, etc.) from generic/dose form name."""
    if not name:
        return None
    m = _RELEASE_RE.search(name)
    return m.group(1).upper() if m else None


def sha256_json(payload: Any) -> str:
    """Deterministic SHA-256 hex digest over canonical JSON."""
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False, default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def sha256_text(text: str | None) -> str | None:
    """Normalized clinical text hash (lowercased, collapsed whitespace)."""
    cleaned = norm_text(text)
    if not cleaned:
        return None
    return hashlib.sha256(cleaned.lower().encode("utf-8")).hexdigest()


def _build_strength_dict(m: re.Match[str]) -> dict[str, Any]:
    raw_str = m.group(0).strip()
    num_str = m.group(1).replace(",", "")
    unit_raw = m.group(2).strip()
    denom_val_str = m.group(3)
    denom_unit_raw = m.group(4)

    try:
        val = Decimal(num_str)
    except InvalidOperation:
        return {"strength_raw": raw_str}

    unit_norm = normalize_strength_unit(unit_raw) or unit_raw
    denom_unit = (normalize_strength_unit(denom_unit_raw) or denom_unit_raw) if denom_unit_raw else None
    denom_val = Decimal(denom_val_str) if denom_val_str else (Decimal("1") if denom_unit else None)

    # Ratio/concentration strengths (e.g. 125 mg/ml, 100 mg / 5 ml) must keep strength_mg = NULL
    strength_mg = None if denom_unit is not None else compute_strength_mg(val, unit_norm)
    return {
        "strength_raw": raw_str,
        "strength_value": val,
        "strength_unit": unit_norm,
        "strength_mg": strength_mg,
        "denominator_value": denom_val,
        "denominator_unit": denom_unit,
    }


def parse_abdm_ingredient_strength(generic_name: str | None) -> dict[str, Any]:
    """Extract strength fields from an ABDM generic name when single-strength is unambiguous."""
    if not generic_name:
        return {}
    matches = list(_STRENGTH_TOKEN_RE.finditer(generic_name))
    if len(matches) != 1:
        return {}
    return _build_strength_dict(matches[0])


def parse_abdm_multi_ingredient_strengths(
    generic_name: str | None,
    ingredient_names: list[str],
) -> list[dict[str, Any]]:
    """Extract per-ingredient strengths only when each ingredient->strength pairing is unambiguous."""
    if not generic_name or not ingredient_names:
        return [{} for _ in ingredient_names]
    if len(ingredient_names) == 1:
        return [parse_abdm_ingredient_strength(generic_name)]

    matches = list(_STRENGTH_TOKEN_RE.finditer(generic_name))
    if len(matches) != len(ingredient_names):
        return [{} for _ in ingredient_names]

    # Match each ingredient's position in canonical_name to the nearest following strength token
    lower_name = generic_name.lower()
    ing_positions: list[tuple[int, int]] = []
    for idx, iname in enumerate(ingredient_names):
        pos = lower_name.find(iname.lower())
        if pos < 0:
            # Try first word of salt (e.g. "Mefenamic" for "Mefenamic acid")
            first_word = iname.lower().split()[0] if iname else ""
            pos = lower_name.find(first_word) if len(first_word) >= 4 else -1
        if pos < 0:
            return [{} for _ in ingredient_names]
        ing_positions.append((pos, idx))

    ing_positions.sort()
    out: list[dict[str, Any]] = [{} for _ in ingredient_names]
    for k, (pos, orig_idx) in enumerate(ing_positions):
        m = matches[k]
        next_pos = ing_positions[k + 1][0] if k + 1 < len(ing_positions) else len(generic_name)
        # Strength token must lie strictly between this ingredient and the next ingredient
        if not (pos < m.start() < next_pos):
            return [{} for _ in ingredient_names]
        out[orig_idx] = _build_strength_dict(m)
    return out


from silver.normalization.snomed_mapping import (
    canonical_ingredient_slug,
    normalize_ingredient_name,
    normalize_medicine_name,
)

def normalize_substance(row: dict[str, Any]) -> dict[str, Any]:
    sctid = validate_sctid(row["id"])
    name = normalize_ingredient_name(norm_text(row.get("name")))
    if not name:
        raise ValueError("Missing substance name")
    out = {
        "snomed_sctid": sctid,
        "ingredient_name": name,
        "ingredient_slug": canonical_ingredient_slug(name) or make_slug(name),
        "cas_number": norm_text(row.get("cas_number")),
        "unii": norm_text(row.get("unii")),
        "description": norm_text(row.get("description")),
        "molecular_weight": norm_text(row.get("molecular_weight")),
        "toxicity": norm_text(row.get("toxicity")),
        "smiles": norm_text(row.get("smiles")),
        "inchi": norm_text(row.get("inchi")),
        "iupac_name": norm_text(row.get("iupac_name")),
        "molecular_formula": norm_text(row.get("molecular_formula")),
        "last_updated_on": row.get("last_updated_on"),
        "raw_hash": sha256_json(row),
    }
    out["row_hash"] = sha256_json({k: v for k, v in out.items() if k != "raw_hash"})
    return out


def normalize_lookup(row: dict[str, Any], *, require_sctid: bool = True) -> dict[str, Any]:
    sctid = validate_sctid(row["id"]) if require_sctid else int(row["id"])
    name = norm_text(row.get("name"))
    if not name:
        raise ValueError("Missing lookup name")
    out = {"sctid": sctid, "name": name, "raw_hash": sha256_json(row)}
    out["row_hash"] = sha256_json({k: v for k, v in out.items() if k != "raw_hash"})
    return out


def normalize_supplier(row: dict[str, Any]) -> dict[str, Any]:
    sctid = validate_sctid(row["id"])
    name = norm_text(row.get("name"))
    if not name:
        raise ValueError("Missing supplier name")
    out = {
        "abdm_supplier_sctid": sctid,
        "party_name": name,
        "normalized_slug": make_slug(name),
        "country": norm_text(row.get("country")),
        "raw_hash": sha256_json(row),
    }
    out["row_hash"] = sha256_json({k: v for k, v in out.items() if k != "raw_hash"})
    return out


def normalize_clinical_drug(
    row: dict[str, Any],
    *,
    substance_names: list[str],
    substance_ids: list[int],
    route_ids: list[int],
) -> tuple[dict[str, Any], list[dict[str, Any]], list[int]]:
    sctid = validate_sctid(row["id"])
    name = normalize_medicine_name(norm_text(row.get("name")))
    if not name:
        raise ValueError("Missing generic canonical_name")

    # Deduplicate ingredient SCTIDs deterministically (Gold v2 blocks duplicate (clinical_drug_id, ingredient_id))
    seen_subs: set[int] = set()
    dedup_pairs: list[tuple[int, str]] = []
    for sid, sname in zip(substance_ids, substance_names):
        clean_sname = normalize_ingredient_name(sname) or sname
        if sid not in seen_subs and clean_sname:
            seen_subs.add(sid)
            dedup_pairs.append((sid, clean_sname))

    strength_list = parse_abdm_multi_ingredient_strengths(name, [sname for _, sname in dedup_pairs])
    ingredients = [
        {
            "abdm_generic_sctid": sctid,
            "substance_sctid": sid,
            "ingredient_order": idx,
            "ingredient_name": sname,
            "ingredient_slug": canonical_ingredient_slug(sname),
            "strength_raw": s_info.get("strength_raw"),
            "strength_value": s_info.get("strength_value"),
            "strength_unit": s_info.get("strength_unit"),
            "strength_mg": s_info.get("strength_mg"),
            "denominator_value": s_info.get("denominator_value"),
            "denominator_unit": s_info.get("denominator_unit"),
        }
        for idx, ((sid, sname), s_info) in enumerate(zip(dedup_pairs, strength_list), 1)
    ]

    salt_parts = [
        f"{ing['ingredient_name']} ({ing['strength_raw']})" if ing.get("strength_raw") else ing["ingredient_name"]
        for ing in ingredients
    ]

    drug = {
        "abdm_generic_sctid": sctid,
        "canonical_name": name,
        "dose_form_sctid": int(row["dose_form_id"]) if row.get("dose_form_id") is not None else None,
        "release_characteristic": extract_release_characteristic(name),
        "salt_composition_display": " + ".join(salt_parts) or None,
        "ingredient_count": len(ingredients),
        "therapeutic_role": norm_text(row.get("therapeutic_role")),
        "indication": norm_text(row.get("indication")),
        "contraindication": norm_text(row.get("contraindication")),
        "drug_interaction": norm_text(row.get("drug_interaction")),
        "abdm_classification": norm_text(row.get("classification")),
        "regulatory_source": norm_text(row.get("source")),
        "last_updated_on": row.get("last_updated_on"),
        "raw_hash": sha256_json(row),
    }
    drug["row_hash"] = sha256_json({k: v for k, v in drug.items() if k != "raw_hash"})
    dedup_routes = sorted(set(int(r) for r in route_ids if r is not None))
    return drug, ingredients, dedup_routes


def normalize_brand(row: dict[str, Any]) -> dict[str, Any]:
    sctid = validate_sctid(row["id"])
    name = normalize_medicine_name(norm_text(row.get("name")))
    if not name:
        raise ValueError("Missing brand name")

    pack_qty, pack_unit = parse_pack(name)
    if pack_qty is not None and not pack_unit:
        pack_qty = None

    out = {
        "abdm_brand_sctid": sctid,
        "brand_drug_name": name,
        "abdm_product_sctid": int(row["product_id"]) if row.get("product_id") is not None else None,
        "abdm_supplier_sctid": int(row["supplier_id"]) if row.get("supplier_id") is not None else None,
        "abdm_generic_sctid": int(row["generic_id"]) if row.get("generic_id") is not None else None,
        "license_number": norm_text(row.get("license_number")),
        "license_status": norm_text(row.get("license_status")),
        "excipient": norm_text(row.get("excipient")),
        "pack_quantity": pack_qty,
        "pack_unit": pack_unit,
        "last_updated_on": row.get("last_updated_on"),
        "raw_hash": sha256_json(row),
    }
    out["row_hash"] = sha256_json({k: v for k, v in out.items() if k != "raw_hash"})
    return out