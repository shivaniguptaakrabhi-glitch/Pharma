"""Query tokenization, SQL LIKE escaping, unit normalization, string similarity, cursors, and JSON helpers."""

from __future__ import annotations

import base64
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
import json
import re
from typing import Any
from uuid import UUID

from pharma_core.errors import ValidationError

STRENGTH_UNIT_ALIASES: dict[str, str] = {
    "g": "g",
    "gm": "g",
    "gms": "g",
    "gram": "g",
    "grams": "g",
    "mg": "mg",
    "mgs": "mg",
    "milligram": "mg",
    "milligrams": "mg",
    "mcg": "mcg",
    "mcgs": "mcg",
    "ug": "mcg",
    "µg": "mcg",
    "μg": "mcg",
    "microgram": "mcg",
    "micrograms": "mcg",
    "kg": "kg",
    "kgs": "kg",
    "kilogram": "kg",
    "kilograms": "kg",
    "iu": "iu",
    "i.u.": "iu",
    "i.u": "iu",
    "au": "au",
    "a.u.": "au",
    "ml": "ml",
    "mls": "ml",
    "l": "l",
    "ltr": "l",
    "%": "%",
    "percent": "%",
}

MASS_UNIT_FACTOR_TO_MG: dict[str, Decimal] = {
    "kg": Decimal("1000000"),
    "g": Decimal("1000"),
    "mg": Decimal("1"),
    "mcg": Decimal("0.001"),
}

DOSAGE_FORM_ALIASES: dict[str, str] = {
    "tab": "tablet",
    "tabs": "tablet",
    "tablet": "tablet",
    "tablets": "tablet",
    "cap": "capsule",
    "caps": "capsule",
    "capsule": "capsule",
    "capsules": "capsule",
    "syp": "syrup",
    "syrup": "syrup",
    "susp": "suspension",
    "suspension": "suspension",
    "inj": "injection",
    "injection": "injection",
    "drop": "drops",
    "drops": "drops",
    "gel": "gel",
    "cream": "cream",
    "oint": "ointment",
    "ointment": "ointment",
    "inhaler": "inhaler",
    "respules": "respules",
    "solution": "solution",
    "powder": "powder",
    "spray": "spray",
}

_STRENGTH_TOKEN_RE = re.compile(
    r"(?<!\w)(\d+(?:\.\d+)?)\s*(mg|mcg|ug|µg|μg|gms?|grams?|g|kg|iu|i\.u\.?|ml|l|%)\b",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class ParsedSearchQuery:
    raw: str
    clean_text: str
    name_text: str
    strength_value: Decimal | None
    strength_unit: str | None
    strength_mg: Decimal | None
    dosage_form_hint: str | None
    is_numeric_sctid: bool
    tokens: tuple[str, ...]
    strengths_mg: tuple[Decimal, ...] = ()


def escape_like(value: str) -> str:
    """Escape SQL LIKE/ILIKE metacharacters ('\\', '%', '_') safely."""
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def encode_cursor(primary_sort: str, entity_id: str) -> str:
    payload = json.dumps({"k": primary_sort, "id": entity_id}, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")


def decode_cursor(token: str) -> tuple[str, str]:
    try:
        padded = token + "=" * (-len(token) % 4)
        raw = base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8")
        obj = json.loads(raw)
        if not isinstance(obj, dict) or not isinstance(obj.get("k"), str) or not isinstance(obj.get("id"), str):
            raise ValueError("Invalid cursor shape")
        UUID(obj["id"])
        return obj["k"], obj["id"]
    except Exception as exc:
        raise ValidationError("Invalid pagination cursor.") from exc


def clamp_pagination(limit: int | None, offset: int | None, default_limit: int = 25) -> tuple[int, int]:
    resolved_limit = min(int(limit), 100) if limit and limit > 0 else default_limit
    resolved_offset = int(offset) if offset and offset > 0 else 0
    return resolved_limit, resolved_offset


def parse_uuid_or_none(value: str | None) -> str | None:
    if not value:
        return None
    try:
        return str(UUID(str(value).strip()))
    except ValueError:
        return None


def normalize_strength_unit(unit: str | None) -> str | None:
    if not unit:
        return None
    cleaned = " ".join(unit.strip().lower().split())
    if not cleaned:
        return None
    if cleaned in STRENGTH_UNIT_ALIASES:
        return STRENGTH_UNIT_ALIASES[cleaned]
    if "/" in cleaned:
        num, den = cleaned.split("/", 1)
        num_norm = STRENGTH_UNIT_ALIASES.get(num.strip(), num.strip())
        den_clean = STRENGTH_UNIT_ALIASES.get(den.strip(), den.strip())
        return f"{num_norm}/{den_clean}"
    return cleaned


def mass_unit_factor_to_mg(unit: str | None) -> Decimal | None:
    canonical = normalize_strength_unit(unit)
    if not canonical:
        return None
    return MASS_UNIT_FACTOR_TO_MG.get(canonical)


def to_mg(value: Decimal | float | str | None, unit: str | None) -> Decimal | None:
    """Convert mass quantity to milligrams when unit is a pure mass unit."""
    if value is None:
        return None
    factor = mass_unit_factor_to_mg(unit)
    if factor is None:
        return None
    try:
        return Decimal(str(value)) * factor
    except InvalidOperation:
        return None


def parse_search_query(raw_query: str | None) -> ParsedSearchQuery:
    """Normalize search text and extract embedded strength/unit and dosage-form hints."""
    raw = (raw_query or "").strip()
    clean = " ".join(raw.split())
    if not clean:
        return ParsedSearchQuery(
            raw="",
            clean_text="",
            name_text="",
            strength_value=None,
            strength_unit=None,
            strength_mg=None,
            dosage_form_hint=None,
            is_numeric_sctid=False,
            tokens=(),
        )

    is_sctid = clean.isdigit() and 6 <= len(clean) <= 18
    strength_val: Decimal | None = None
    strength_unit: str | None = None
    strength_mg: Decimal | None = None
    all_strengths_mg: list[Decimal] = []

    working = clean
    matches = list(_STRENGTH_TOKEN_RE.finditer(clean))
    if matches:
        for idx, m_s in enumerate(matches):
            try:
                sv = Decimal(m_s.group(1))
                su = normalize_strength_unit(m_s.group(2))
                smg = to_mg(sv, su)
                if idx == 0:
                    strength_val, strength_unit, strength_mg = sv, su, smg
                if smg is not None:
                    all_strengths_mg.append(smg)
            except InvalidOperation:
                pass
        working = _STRENGTH_TOKEN_RE.sub(" ", working).strip()

    dosage_hint: str | None = None
    kept_tokens: list[str] = []
    words = working.split()
    for tok in words:
        low = tok.lower().strip(",.;:-()[]{}")
        if not low:
            continue
        if low in DOSAGE_FORM_ALIASES and dosage_hint is None and len(words) > 1:
            dosage_hint = DOSAGE_FORM_ALIASES[low]
            continue
        kept_tokens.append(low)

    name_text = " ".join(kept_tokens).strip() or clean.lower()
    return ParsedSearchQuery(
        raw=raw,
        clean_text=clean,
        name_text=name_text,
        strength_value=strength_val,
        strength_unit=strength_unit,
        strength_mg=strength_mg,
        dosage_form_hint=dosage_hint,
        is_numeric_sctid=is_sctid,
        tokens=tuple(kept_tokens),
        strengths_mg=tuple(all_strengths_mg),
    )


def string_similarity(a: str | None, b: str | None) -> float:
    """Normalized trigram Jaccard similarity (matching PostgreSQL pg_trgm semantics)."""
    s1 = f"  {' '.join((a or '').lower().split())} "
    s2 = f"  {' '.join((b or '').lower().split())} "
    if len(s1.strip()) == 0 or len(s2.strip()) == 0:
        return 0.0
    g1 = {s1[i : i + 3] for i in range(max(0, len(s1) - 2))}
    g2 = {s2[i : i + 3] for i in range(max(0, len(s2) - 2))}
    if not g1 or not g2:
        return 0.0
    return len(g1 & g2) / len(g1 | g2)


def to_json_safe(value: Any) -> Any:
    """Convert PostgreSQL/Python rich types (UUID, Decimal, datetime, date) cleanly for JSON & Redis."""
    if value is None or isinstance(value, (bool, int, str, float)):
        return value
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(k): to_json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [to_json_safe(item) for item in value]
    return str(value)
