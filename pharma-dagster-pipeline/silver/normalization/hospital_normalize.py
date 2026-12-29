"""Silver-stage normalization for tenant-scoped hospital formulary records."""

from __future__ import annotations

import math
from typing import Any
from uuid import UUID

from silver.normalization.abdm_normalize import (
    extract_release_characteristic,
    make_slug,
    norm_text,
    parse_abdm_ingredient_strength,
    sha256_json,
    validate_sctid,
)

ALLOWED_FORMULARY_STATUSES = frozenset({"active", "restricted", "non_formulary", "retired"})
_STATUS_ALIASES = {"preferred": "active", "standard": "active"}


def _parse_non_negative_float(raw: Any, field_name: str, *, default: float | None = None) -> float | None:
    if raw is None or (isinstance(raw, str) and raw.strip() == ""):
        return default
    try:
        val = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid numeric value for {field_name}: {raw!r}") from exc
    if val < 0:
        raise ValueError(f"{field_name} cannot be negative: {val}")
    return val


def _parse_non_negative_int(raw: Any, field_name: str, *, default: int = 0) -> int:
    if raw is None or (isinstance(raw, str) and raw.strip() == ""):
        return default
    if isinstance(raw, bool):
        raise ValueError(f"Invalid integer value for {field_name}: {raw!r}")
    try:
        fval = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid integer value for {field_name}: {raw!r}") from exc
    if not math.isfinite(fval) or not fval.is_integer():
        raise ValueError(f"Fractional or non-finite integer value for {field_name}: {raw!r}")
    val = int(fval)
    if val < 0:
        raise ValueError(f"{field_name} cannot be negative: {val}")
    return val


def _parse_bool(raw: Any, *, default: bool = True) -> bool:
    if raw is None or (isinstance(raw, str) and raw.strip() == ""):
        return default
    if isinstance(raw, bool):
        return raw
    s = str(raw).strip().lower()
    if s in {"1", "true", "yes", "y", "active"}:
        return True
    if s in {"0", "false", "no", "n", "inactive"}:
        return False
    raise ValueError(f"Invalid boolean flag: {raw!r}")


def _parse_aliases(raw: Any) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, list):
        items = [norm_text(str(x)) for x in raw]
    else:
        items = [norm_text(part) for part in str(raw).split("|")]
    seen: set[str] = set()
    out: list[str] = []
    for item in items:
        if item and item.lower() not in seen:
            seen.add(item.lower())
            out.append(item)
    return out


def normalize_hospital_record(
    raw: dict[str, Any],
    *,
    default_tenant_id: str | None = None,
) -> dict[str, Any]:
    """Validate and normalize one raw hospital formulary item into the Silver contract."""
    raw_tenant = raw.get("tenant_id") or default_tenant_id
    if not raw_tenant:
        raise ValueError("Missing required tenant_id.")
    try:
        tenant_id = str(UUID(str(raw_tenant).strip()))
    except ValueError as exc:
        raise ValueError(f"Invalid tenant_id UUID: {raw_tenant!r}") from exc

    local_drug_code = norm_text(str(raw.get("local_drug_code") or raw.get("local_code") or ""))
    if not local_drug_code:
        raise ValueError("Missing required local_drug_code.")

    local_name = norm_text(str(raw.get("local_name") or raw.get("medicine_name") or ""))
    if not local_name:
        raise ValueError(f"Missing required local_name for local_drug_code={local_drug_code!r}.")

    generic_name = norm_text(str(raw.get("generic_name") or raw.get("salt_composition") or "")) or None
    strength_input = norm_text(str(raw.get("strength") or raw.get("strength_raw") or ""))
    parsed_strength = parse_abdm_ingredient_strength(strength_input or local_name)

    dose_form = norm_text(str(raw.get("dose_form") or raw.get("dosage_form") or "")) or None
    manufacturer = norm_text(str(raw.get("manufacturer") or raw.get("marketer") or "")) or None
    release_char = extract_release_characteristic(local_name) or extract_release_characteristic(dose_form)

    status_raw = (norm_text(str(raw.get("formulary_status") or "active")) or "active").lower()
    status_raw = _STATUS_ALIASES.get(status_raw, status_raw)
    if status_raw not in ALLOWED_FORMULARY_STATUSES:
        raise ValueError(f"Unsupported formulary_status {status_raw!r}; expected one of {sorted(ALLOWED_FORMULARY_STATUSES)}")

    abdm_sctid_raw = raw.get("abdm_generic_sctid") or raw.get("abdm_sctid")
    abdm_generic_sctid = validate_sctid(abdm_sctid_raw) if abdm_sctid_raw not in (None, "") else None
    tata_1mg_id = norm_text(str(raw.get("tata_1mg_id") or raw.get("legacy_medicine_id") or "")) or None

    mrp = _parse_non_negative_float(raw.get("mrp"), "mrp", default=None)
    raw_contract = raw.get("contract_price")
    if raw_contract is None or (isinstance(raw_contract, str) and raw_contract.strip() == ""):
        raw_contract = raw.get("procurement_cost")
    contract_price = _parse_non_negative_float(raw_contract, "contract_price", default=mrp)
    stock_qty = _parse_non_negative_int(raw.get("stock_qty"), "stock_qty", default=0)
    reorder_level = _parse_non_negative_int(raw.get("reorder_level"), "reorder_level", default=0)
    is_active = _parse_bool(raw.get("is_active"), default=True)
    aliases = _parse_aliases(raw.get("aliases"))

    canonical_fields = {
        "tenant_id": tenant_id,
        "local_drug_code": local_drug_code,
        "local_name": local_name,
        "normalized_name": make_slug(local_name),
        "generic_name": generic_name,
        "strength_raw": parsed_strength.get("strength_raw") or (strength_input or None),
        "strength_value": parsed_strength.get("strength_value"),
        "strength_unit": parsed_strength.get("strength_unit"),
        "strength_mg": parsed_strength.get("strength_mg"),
        "dose_form": dose_form,
        "release_characteristic": release_char,
        "manufacturer": manufacturer,
        "formulary_status": status_raw,
        "is_active": is_active,
        "abdm_generic_sctid": abdm_generic_sctid,
        "tata_1mg_id": tata_1mg_id,
        "mrp": mrp,
        "contract_price": contract_price,
        "stock_qty": stock_qty,
        "reorder_level": reorder_level,
        "aliases": aliases,
    }
    canonical_fields["raw_hash"] = sha256_json(raw)
    canonical_fields["row_hash"] = sha256_json(
        {k: v for k, v in canonical_fields.items() if k != "raw_hash"}
    )
    return canonical_fields
