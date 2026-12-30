"""Silver ETL: incrementally parse raw Tata 1mg JSON/JSONL, validate & normalize with Pydantic."""

from __future__ import annotations
import argparse
import codecs
import hashlib
import json
import logging
import os
import re
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterator
from urllib.parse import quote

from dotenv import load_dotenv
from pydantic import AnyUrl, BaseModel, ConfigDict, HttpUrl, ValidationError, field_validator, model_validator

from bronze.tata_1mg.extractor import prune_empty
from bronze.tata_1mg.r2_upload import get_s3_client, list_existing_keys, upload_file_to_s3

load_dotenv()
logger = logging.getLogger(__name__)

IST = timezone(timedelta(hours=5, minutes=30))
_PREFIX_RE = re.compile(r"^[A-Za-z]\)\s*")
_PINCODE_RE = re.compile(r"\b(\d{3}\s?\d{3})\b")
_WS_RE = re.compile(r"\s+")
_MEASURE_UNIT_PREFIX_RE = re.compile(r"^(ml|gm|g|mg|mcg|kg|l|iu)\b", re.I)
_PACK_UNIT_VARIANT_RE = re.compile(
    r"^(?:"
    r"(?:soft\s+gelatin\s+)?(?P<softcap>capsules?)"
    r"|(?P<form>tablets?|capsules?)(?:\s+(?:sr|dt|md|pr|er|cr|xr|dr|mr|ir|dsr))+"
    r")$"
)
_TZ_SUFFIX_RE = re.compile(r"\s*(?:\((IST|UTC)\)|\b(IST|UTC))\s*$", re.I)
_STRENGTH_SPLIT_RE = re.compile(r"^\s*(\d[\d,]*(?:\.\d+)?)\s*(?:([a-zA-Z%µμ][a-zA-Z%µμ0-9/.\s-]*))?\s*$")
_SALT_PAREN_RE = re.compile(r"^\s*(.+?)\s*\(\s*(\d[^()]*)\s*\)\s*$")
_SALT_TRAILING_RE = re.compile(
    r"^\s*(.+?)\s+(\d[\d,]*(?:\.\d+)?)\s*"
    r"([a-zA-Z%µμ][a-zA-Z%µμ0-9]*(?:\s*/\s*\d*\s*[a-zA-Z0-9]+)?(?:\s+(?:w/v|w/w|v/v|million\s+spores|million|billion|spores|cfu))?)\s*$",
    re.I,
)
_STRENGTH_UNIT_RE = re.compile(
    r"^\s*(\d[\d,]*(?:\.\d+)?)\s*([a-zA-Z%µμ/0-9]+(?:\s*/\s*\d*\s*[a-zA-Z0-9]+)?(?:\s+(?:w/v|w/w|v/v|million\s+spores|million|billion|spores|cfu))?)\s*$",
    re.I,
)
_TOP_LEVEL_SEP_RE = re.compile(r"\s*\+\s*|\s*&\s*|\s+\band\b\s+|(?<!\d),\s*(?!\d)", re.I)
_CHEM_PREFIX_COMMA_RE = re.compile(r"(?:^|[\s(])(?:alpha|beta|gamma|delta|dl|[dlnors]|\d+)$", re.I)
_HAS_STRENGTH_HINT_RE = re.compile(
    r"\d+(?:\.\d+)?\s*(?:mg|mcg|ug|µg|μg|gm|g|kg|ml|l|iu|%|w/v|w/w|v/v|milligrams?|micrograms?|grams?|cfu|spores)\b",
    re.I,
)


def _should_split_sep(left_part: str, sep: str) -> bool:
    s = sep.strip().lower()
    if s in {"+", "&"}:
        return True
    if s == "and":
        return bool(_HAS_STRENGTH_HINT_RE.search(left_part))
    if s == ",":
        if _CHEM_PREFIX_COMMA_RE.search(left_part.strip()):
            return False
        return bool(_HAS_STRENGTH_HINT_RE.search(left_part))
    return True


def _split_salt_parts(text: str) -> list[str]:
    """Split combined salt composition strings outside parentheses on '+', '&', or strength-qualified ',' / 'and'."""
    segments: list[str] = []
    depth = 0
    chunk_start = 0
    top_chunks: list[tuple[bool, str]] = []
    for idx, ch in enumerate(text):
        if ch == "(":
            if depth == 0 and idx > chunk_start:
                top_chunks.append((False, text[chunk_start:idx]))
                chunk_start = idx
            depth += 1
        elif ch == ")" and depth > 0:
            depth -= 1
            if depth == 0:
                top_chunks.append((True, text[chunk_start : idx + 1]))
                chunk_start = idx + 1
    if chunk_start < len(text):
        top_chunks.append((depth > 0, text[chunk_start:]))

    current = ""
    for in_parens, piece in top_chunks:
        if in_parens:
            current += piece
            continue
        pos = 0
        for m in _TOP_LEVEL_SEP_RE.finditer(piece):
            before = piece[pos : m.start()]
            candidate_left = (current + before).strip()
            if _should_split_sep(candidate_left, m.group(0)):
                if candidate_left:
                    segments.append(candidate_left)
                current = ""
            else:
                current += before + m.group(0)
            pos = m.end()
        current += piece[pos:]
    if current.strip():
        segments.append(current.strip())
    return segments or [text]


def parse_salt_ingredients(salt_text: str) -> list[dict[str, Any]]:
    """Parse combined salt composition strings into individual name/strength/unit/raw dicts.

    Runs in Silver normalization so any combined `salt_composition` (whether raw or already
    staged in R2) decomposes cleanly into individual rows with separate name, number, and unit.
    """
    if not salt_text:
        return []
    text = _WS_RE.sub(" ", str(salt_text)).strip()
    if not text:
        return []
    parts = _split_salt_parts(text)

    ingredients: list[dict[str, Any]] = []
    for part in parts:
        m_paren = _SALT_PAREN_RE.match(part)
        if m_paren:
            name = m_paren.group(1).strip()
            raw_strength = m_paren.group(2).strip()
            item: dict[str, Any] = {
                "ingredient_name": name,
                "ingredient_strength_raw": raw_strength,
            }
            sm = _STRENGTH_UNIT_RE.match(raw_strength)
            if sm:
                item["ingredient_strength"] = sm.group(1).replace(",", "")
                item["ingredient_unit"] = sm.group(2).strip()
            else:
                item["ingredient_strength"] = raw_strength
            ingredients.append(item)
            continue

        m_trail = _SALT_TRAILING_RE.match(part)
        if m_trail:
            raw_num = m_trail.group(2)
            raw_unit = m_trail.group(3).strip()
            raw_joined = part[m_trail.start(2):].strip()
            ingredients.append(
                {
                    "ingredient_name": m_trail.group(1).strip(),
                    "ingredient_strength_raw": raw_joined,
                    "ingredient_strength": raw_num.replace(",", ""),
                    "ingredient_unit": raw_unit,
                }
            )
            continue

        ingredients.append({"ingredient_name": part})
    return ingredients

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
    "millilitre": "ml",
    "milliliter": "ml",
    "l": "l",
    "ltr": "l",
    "litre": "l",
    "liter": "l",
}

MASS_UNIT_TO_MG: dict[str, Decimal] = {
    "kg": Decimal("1000000"),
    "g": Decimal("1000"),
    "mg": Decimal("1"),
    "mcg": Decimal("0.001"),
}


def normalize_strength_unit(unit: str | None) -> str | None:
    """Canonicalize ingredient strength units (e.g. gm -> g, ug -> mcg, gm / 15 ml -> g/15ml)."""
    if unit is None:
        return None
    cleaned = _WS_RE.sub(" ", str(unit)).strip().lower()
    if not cleaned:
        return None
    if cleaned in STRENGTH_UNIT_ALIASES:
        return STRENGTH_UNIT_ALIASES[cleaned]
    if "/" in cleaned:
        num, den = (part.strip() for part in cleaned.split("/", 1))
        num_norm = STRENGTH_UNIT_ALIASES.get(num, num)
        den_norm = re.sub(r"^(\d+(?:\.\d+)?)\s+([a-z%µμ]+)$", r"\1\2", den)
        return f"{num_norm}/{den_norm}"
    return cleaned


def compute_strength_mg(value: Decimal | None, unit: str | None) -> Decimal | None:
    """Convert mass-unit ingredient strengths (mcg, mg, g, kg) into comparable milligrams."""
    if value is None:
        return None
    canonical_unit = normalize_strength_unit(unit)
    factor = MASS_UNIT_TO_MG.get(canonical_unit or "")
    if factor is None:
        return None
    return value * factor

PACK_UNIT_ALIASES = {
    "tablets": "tablet",
    "tablet": "tablet",
    "capsules": "capsule",
    "capsule": "capsule",
    "suppositories": "suppository",
    "suppository": "suppository",
    "strips": "strip",
    "strip": "strip",
    "bottles": "bottle",
    "bottle": "bottle",
    "vials": "vial",
    "vial": "vial",
    "ampoules": "ampoule",
    "ampoule": "ampoule",
    "tubes": "tube",
    "tube": "tube",
    "sachets": "sachet",
    "sachet": "sachet",
    "drops": "drop",
    "drop": "drop",
    "gms": "gm",
    "grams": "gm",
    "gram": "gm",
    "g": "gm",
}

_MAX_STREAM_BUFFER_CHARS = 32 * 1024 * 1024


class JSONStreamError(ValueError):
    """Syntax or framing error during incremental JSON/JSONL parsing with exact location."""

    def __init__(
        self,
        message: str,
        *,
        line: int,
        col: int,
        char_offset: int,
        record_index: int,
        source: str = "<stream>",
    ) -> None:
        self.line = line
        self.col = col
        self.char_offset = char_offset
        self.record_index = record_index
        self.source = source
        super().__init__(
            f"{source}:{line}:{col} (char {char_offset}, record #{record_index}): {message}"
        )


def _advance_location(text: str, line: int, col: int, char_offset: int) -> tuple[int, int, int]:
    """Update 1-based (line, col) and 0-based char_offset after consuming `text`."""
    if not text:
        return line, col, char_offset
    newlines = text.count("\n")
    if newlines:
        line += newlines
        col = len(text) - text.rfind("\n")
    else:
        col += len(text)
    return line, col, char_offset + len(text)


def _parse_ist_utc_or_iso_timestamp(v: Any) -> datetime | None:
    """Parse missing, (IST)/(UTC), or ISO timestamps; reject non-empty invalid timestamps."""
    if v is None:
        return None
    if isinstance(v, bool) or isinstance(v, (int, float, list, dict)):
        raise ValueError(f"Invalid timestamp value: {v!r}")
    if isinstance(v, datetime):
        return v
    if not isinstance(v, str):
        raise ValueError(f"Invalid timestamp value: {v!r}")

    text = _WS_RE.sub(" ", v).strip()
    if not text:
        return None

    tz_match = _TZ_SUFFIX_RE.search(text)
    if tz_match:
        tz_label = (tz_match.group(1) or tz_match.group(2)).upper()
        tz = IST if tz_label == "IST" else timezone.utc
        body = text[: tz_match.start()].strip()
        for fmt in (
            "%d %b %Y | %I:%M %p",
            "%d %B %Y | %I:%M %p",
            "%d %b %Y | %H:%M",
            "%d %B %Y | %H:%M",
            "%d %b %Y %I:%M %p",
            "%Y-%m-%d %H:%M:%S",
            "%Y-%m-%d %H:%M",
        ):
            try:
                return datetime.strptime(body, fmt).replace(tzinfo=tz)
            except ValueError:
                continue
        raise ValueError(f"Invalid {tz_label} timestamp format: {v!r}")

    # Require full date/time ISO string (reject bare year/short numbers)
    iso_candidate = text[:-1] + "+00:00" if text.endswith(("Z", "z")) else text
    if re.fullmatch(
        r"\d{4}-\d{2}-\d{2}(?:[Tt ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:[+-]\d{2}:?\d{2})?)?",
        iso_candidate,
    ):
        try:
            return datetime.fromisoformat(iso_candidate)
        except ValueError as exc:
            raise ValueError(f"Invalid ISO timestamp: {v!r}") from exc

    raise ValueError(f"Invalid timestamp string: {v!r}")


def _empty_to_none(v: Any) -> Any:
    if v is None:
        return None
    if isinstance(v, str) and not v.strip():
        return None
    if isinstance(v, (list, dict)) and len(v) == 0:
        return None
    return v


class NormalizedIngredient(BaseModel):
    """Validated active ingredient entry with split numeric/unit strength, mg base value & raw preservation."""

    model_config = ConfigDict(extra="allow")

    ingredient_name: str
    ingredient_slug: str = ""
    ingredient_strength_raw: str | None = None
    strength_value: Decimal | None = None
    strength_unit: str | None = None
    strength_mg: Decimal | None = None

    @model_validator(mode="before")
    @classmethod
    def _split_strength_fields(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        out = dict(data)
        raw_strength = out.pop("ingredient_strength", None)
        if out.get("ingredient_strength_raw") is not None:
            raw_strength = out.get("ingredient_strength_raw")
        raw_unit = out.pop("ingredient_unit", None)
        if out.get("strength_unit") is not None:
            raw_unit = out.get("strength_unit")
        if raw_strength is None and out.get("strength_value") is None and isinstance(out.get("ingredient_name"), str):
            inline_parsed = parse_salt_ingredients(out["ingredient_name"])
            if len(inline_parsed) == 1 and inline_parsed[0].get("ingredient_strength"):
                out["ingredient_name"] = inline_parsed[0]["ingredient_name"]
                raw_strength = inline_parsed[0].get("ingredient_strength_raw") or inline_parsed[0].get("ingredient_strength")
                if raw_unit is None:
                    raw_unit = inline_parsed[0].get("ingredient_unit")

        unit_clean = normalize_strength_unit(raw_unit) if raw_unit is not None else None

        if raw_strength is not None and not isinstance(raw_strength, bool):
            raw_text = _WS_RE.sub(" ", str(raw_strength)).strip()
            if raw_text:
                out["ingredient_strength_raw"] = raw_text
                if isinstance(raw_strength, Decimal):
                    out.setdefault("strength_value", raw_strength)
                elif isinstance(raw_strength, (int, float)):
                    out.setdefault("strength_value", Decimal(str(raw_strength)))
                else:
                    m = _STRENGTH_SPLIT_RE.fullmatch(raw_text)
                    if m:
                        out.setdefault("strength_value", Decimal(m.group(1).replace(",", "")))
                        inline_unit = normalize_strength_unit(m.group(2))
                        if inline_unit and not unit_clean:
                            unit_clean = inline_unit
        if unit_clean:
            out["strength_unit"] = unit_clean
        return out

    @field_validator("ingredient_name")
    @classmethod
    def _clean_name(cls, v: str) -> str:
        return _WS_RE.sub(" ", v).strip()

    @model_validator(mode="after")
    def _set_slug_and_mg(self) -> "NormalizedIngredient":
        if self.ingredient_name and not self.ingredient_slug:
            from silver.normalization.snomed_mapping import canonical_ingredient_slug

            self.ingredient_slug = canonical_ingredient_slug(self.ingredient_name)
        if self.strength_unit is not None:
            self.strength_unit = normalize_strength_unit(self.strength_unit)
        if self.strength_mg is None:
            self.strength_mg = compute_strength_mg(self.strength_value, self.strength_unit)
        return self


class NormalizedSafetyAdvice(BaseModel):
    """Validated safety advice entry (preserves extra nested fields)."""

    model_config = ConfigDict(extra="allow")

    status: str | None = None
    description: str | None = None

    @field_validator("status", "description", mode="before")
    @classmethod
    def _strip_text(cls, v: Any) -> str | None:
        if v is None:
            return None
        s = _WS_RE.sub(" ", str(v)).strip()
        return s or None


class NormalizedDrugInteraction(BaseModel):
    """Validated drug-drug interaction entry (preserves extra nested fields)."""

    model_config = ConfigDict(extra="allow")

    drug: str | None = None
    severity: str | None = None
    route: str | None = None
    effect: str | None = None
    advice: str | None = None


class NormalizedFoodInteraction(BaseModel):
    """Validated food interaction entry (preserves extra nested fields)."""

    model_config = ConfigDict(extra="allow")

    factor: str | None = None
    severity: str | None = None
    effect: str | None = None
    advice: str | None = None


class NormalizedMedicine(BaseModel):
    """Normalized Silver-layer schema preserving all 63+ observed fields and nested extras."""

    model_config = ConfigDict(extra="allow")

    medicine_id: str
    medicineName: str | None = None
    generic_name: str | None = None
    brand_name: str | None = None
    medicine_type: str | None = None
    dosage_form: str | None = None
    strength: str | None = None
    route_of_administration: str | None = None
    salt_composition: str | None = None
    combination_type: str | None = None
    prescription_required: bool | None = None
    therapeutic_class: str | None = None
    drug_category: str | None = None
    dosage_unit: str | None = None
    habit_forming: bool | None = None
    ingredients: list[NormalizedIngredient] | None = None

    use_of: list[str] | None = None
    introduction: str | None = None
    benefits: str | None = None
    description: str | None = None
    mechanism_of_action: str | None = None
    how_to_use: str | None = None
    if_miss: str | None = None
    fact_box: dict[str, Any] | None = None

    warnings_and_precautions: list[str] | None = None
    safety_advise: dict[str, NormalizedSafetyAdvice | str | dict[str, Any]] | None = None
    common_side_effect: list[str] | None = None
    drug_drug_interactions: list[NormalizedDrugInteraction] | None = None
    food_interactions: list[NormalizedFoodInteraction] | None = None
    alcoholInteraction: NormalizedSafetyAdvice | None = None
    pregnancyInteraction: NormalizedSafetyAdvice | None = None
    lactationInteraction: NormalizedSafetyAdvice | None = None
    drivingInteraction: NormalizedSafetyAdvice | None = None
    kidneyInteraction: NormalizedSafetyAdvice | None = None
    liverInteraction: NormalizedSafetyAdvice | None = None

    composition_per_unit: str | None = None
    packaging: str | None = None
    package: str | None = None
    pack_quantity: Decimal | None = None
    pack_unit: str | None = None
    packaging_type: str | None = None
    storage: str | None = None
    storage_temperature_min: Decimal | None = None
    storage_temperature_max: Decimal | None = None
    protect_from_light: bool | None = None
    protect_from_moisture: bool | None = None

    product_image_url: HttpUrl | None = None
    product_images: list[HttpUrl] | None = None
    image_s3_key: str | None = None
    image_storage_url: str | None = None
    local_image_path: str | None = None

    manufacturers: str | None = None
    manufacturer_id: str | None = None
    manufacturer_address: str | None = None
    manufacturer_pincode: str | None = None
    marketer_name: str | None = None
    marketer_address: str | None = None
    marketer_pincode: str | None = None

    mrp: Decimal | None = None
    price_currency: str | None = None
    price_per_unit: Decimal | None = None
    availability_status: str | None = None

    source_name: str | None = "Tata 1mg"
    source_url: HttpUrl | None = None
    source_product_id: str | None = None
    source_last_updated: datetime | None = None
    lastupdate: datetime | None = None
    reviewed_by: str | None = None
    extracted_at: datetime | None = None
    extraction_version: str | None = None
    content_hash: str | None = None

    @field_validator("medicine_id")
    @classmethod
    def _require_non_empty_id(cls, v: str) -> str:
        cleaned = v.strip()
        if not cleaned:
            raise ValueError("medicine_id cannot be empty")
        return cleaned

    @field_validator(
        "medicineName",
        "generic_name",
        "brand_name",
        "medicine_type",
        "dosage_form",
        "strength",
        "route_of_administration",
        "salt_composition",
        "combination_type",
        "dosage_unit",
        "introduction",
        "benefits",
        "description",
        "mechanism_of_action",
        "how_to_use",
        "if_miss",
        "composition_per_unit",
        "packaging",
        "package",
        "packaging_type",
        "storage",
        "price_currency",
        "source_name",
        "source_product_id",
        "reviewed_by",
        "extraction_version",
        "content_hash",
        "manufacturer_id",
        "manufacturer_pincode",
        "marketer_pincode",
        mode="before",
    )
    @classmethod
    def _normalize_optional_text(cls, v: Any) -> str | None:
        if v is None:
            return None
        s = _WS_RE.sub(" ", str(v)).strip()
        return s or None

    @field_validator("therapeutic_class", "drug_category", mode="before")
    @classmethod
    def _normalize_category_fields(cls, v: Any) -> str | None:
        """Apply consistent Title Case across therapeutic_class & drug_category while preserving acronyms.

        Rule:
        - Collapse internal whitespace and preserve hierarchy separators (e.g. ``>``).
        - Keep clinical/regulatory acronyms (``CNS``, ``RX``, ``OTC``, ``ENT``, ``HIV``, ``AIDS``,
          ``UTI``, ``GIT``, ``CVS``, ``TB``, ``IV``, ``IM``, ``DNA``, ``RNA``) uppercase.
        - Title-case all-uppercase or all-lowercase tokens consistently.
        """
        if v is None:
            return None
        cleaned = _WS_RE.sub(" ", str(v)).strip()
        if not cleaned:
            return None
        acronyms = {"CNS", "RX", "OTC", "ENT", "HIV", "AIDS", "UTI", "GIT", "CVS", "TB", "IV", "IM", "DNA", "RNA"}
        out_tokens: list[str] = []
        for token in cleaned.split(" "):
            upper = token.upper()
            if upper in acronyms:
                out_tokens.append(upper)
            elif token.isalpha() and (token.isupper() or token.islower()):
                out_tokens.append(token.title())
            else:
                out_tokens.append(token)
        return " ".join(out_tokens)

    @field_validator("manufacturers", "manufacturer_address", "marketer_name", "marketer_address", mode="before")
    @classmethod
    def _strip_label_prefix(cls, v: Any) -> str | None:
        if v is None:
            return None
        cleaned = _PREFIX_RE.sub("", str(v).strip())
        cleaned = _WS_RE.sub(" ", cleaned).strip()
        return cleaned or None

    @field_validator("availability_status", mode="before")
    @classmethod
    def _normalize_availability(cls, v: Any) -> str | None:
        if v is None:
            return None
        cleaned = _WS_RE.sub(" ", str(v)).strip().lower().replace(" ", "_")
        return cleaned or None

    @field_validator("pack_unit", mode="before")
    @classmethod
    def _normalize_pack_unit(cls, v: Any) -> str | None:
        if v is None:
            return None
        cleaned = _WS_RE.sub(" ", str(v)).strip().lower()
        if not cleaned:
            return None
        if cleaned in PACK_UNIT_ALIASES:
            return PACK_UNIT_ALIASES[cleaned]
        m = _MEASURE_UNIT_PREFIX_RE.match(cleaned)
        if m:
            return PACK_UNIT_ALIASES.get(m.group(1), m.group(1))
        vm = _PACK_UNIT_VARIANT_RE.match(cleaned)
        if vm:
            base = vm.group("softcap") or vm.group("form")
            return PACK_UNIT_ALIASES.get(base, base)
        return cleaned

    @field_validator("use_of", "warnings_and_precautions", "common_side_effect", mode="before")
    @classmethod
    def _normalize_text_list(cls, v: Any) -> list[str] | None:
        v = _empty_to_none(v)
        if v is None:
            return None
        if isinstance(v, str):
            s = _WS_RE.sub(" ", v).strip()
            return [s] if s else None
        if isinstance(v, list):
            items = [_WS_RE.sub(" ", str(item)).strip() for item in v if item is not None]
            items = [item for item in items if item]
            return items or None
        s = _WS_RE.sub(" ", str(v)).strip()
        return [s] if s else None

    @field_validator(
        "alcoholInteraction",
        "pregnancyInteraction",
        "lactationInteraction",
        "drivingInteraction",
        "kidneyInteraction",
        "liverInteraction",
        mode="before",
    )
    @classmethod
    def _normalize_interaction(cls, v: Any) -> Any:
        v = _empty_to_none(v)
        if v is None:
            return None
        if isinstance(v, str):
            s = _WS_RE.sub(" ", v).strip()
            return {"description": s} if s else None
        return v

    @field_validator(
        "pack_quantity",
        "mrp",
        "price_per_unit",
        "storage_temperature_min",
        "storage_temperature_max",
        mode="before",
    )
    @classmethod
    def _coerce_optional_number(cls, v: Any) -> Any:
        v = _empty_to_none(v)
        if v is None:
            return None
        if isinstance(v, float):
            return Decimal(str(v))
        return v

    @field_validator("pack_quantity")
    @classmethod
    def _validate_pack_quantity(cls, v: Decimal | None) -> Decimal | None:
        if v is not None and v <= 0:
            raise ValueError("pack_quantity must be > 0")
        return v

    @field_validator("mrp", "price_per_unit")
    @classmethod
    def _validate_non_negative_price(cls, v: Decimal | None) -> Decimal | None:
        if v is not None and v < 0:
            raise ValueError("price must be >= 0")
        if v is not None and v == 0:
            return None  # 0 means "no price listed" (e.g. vaccines); Gold requires a stored price to be > 0
        return v

    @field_validator("product_image_url", "source_url", mode="before")
    @classmethod
    def _empty_url_to_none(cls, v: Any) -> Any:
        if v is None:
            return None
        if isinstance(v, str) and not v.strip():
            return None
        return v

    @field_validator("product_images", mode="before")
    @classmethod
    def _clean_image_list(cls, v: Any) -> Any:
        if not v:
            return None
        if isinstance(v, list):
            cleaned = [x.strip() if isinstance(x, str) else x for x in v if x and (not isinstance(x, str) or x.strip())]
            return cleaned or None
        return v

    @field_validator("source_last_updated", "lastupdate", "extracted_at", mode="before")
    @classmethod
    def _parse_timestamp(cls, v: Any) -> datetime | None:
        return _parse_ist_utc_or_iso_timestamp(v)

    @model_validator(mode="after")
    def _enrich_fields(self) -> "NormalizedMedicine":
        needs_salt_split = self.salt_composition and (
            not self.ingredients
            or all(i.strength_value is None and i.ingredient_strength_raw is None for i in self.ingredients)
        )
        if needs_salt_split and self.salt_composition:
            parsed_ingredients = parse_salt_ingredients(self.salt_composition)
            if parsed_ingredients and (
                not self.ingredients
                or any(p.get("ingredient_strength") for p in parsed_ingredients)
            ):
                self.ingredients = [NormalizedIngredient.model_validate(item) for item in parsed_ingredients]

        if self.ingredients:
            if not self.generic_name:
                self.generic_name = ", ".join(i.ingredient_name for i in self.ingredients if i.ingredient_name) or None
            if not self.combination_type:
                self.combination_type = "Combination" if len(self.ingredients) > 1 else "Single"
            if not self.strength:
                parts = [
                    i.ingredient_strength_raw
                    or (f"{i.strength_value}{i.strength_unit or ''}".strip() if i.strength_value is not None else "")
                    for i in self.ingredients
                ]
                strength_text = " + ".join(p for p in parts if p)
                if strength_text:
                    self.strength = strength_text

        if self.manufacturer_address and not self.manufacturer_pincode:
            m = _PINCODE_RE.search(self.manufacturer_address)
            if m:
                self.manufacturer_pincode = m.group(1).replace(" ", "")
        if self.marketer_address and not self.marketer_pincode:
            m = _PINCODE_RE.search(self.marketer_address)
            if m:
                self.marketer_pincode = m.group(1).replace(" ", "")
        return self


def _iter_decoded_text(byte_chunks: Iterator[bytes], source: str) -> Iterator[str]:
    """Incrementally decode UTF-8 byte chunks (stripping optional leading BOM)."""
    utf8_decoder = codecs.getincrementaldecoder("utf-8")("strict")
    first_text = True
    char_offset = 0
    for chunk in byte_chunks:
        if not chunk:
            continue
        try:
            text = utf8_decoder.decode(chunk, final=False)
        except UnicodeDecodeError as exc:
            raise JSONStreamError(
                f"Invalid UTF-8 byte sequence: {exc}",
                line=1,
                col=1,
                char_offset=char_offset + exc.start,
                record_index=0,
                source=source,
            ) from exc
        if first_text and text:
            if text.startswith("\ufeff"):
                text = text[1:]
            first_text = False
        if text:
            char_offset += len(text)
            yield text

    try:
        tail = utf8_decoder.decode(b"", final=True)
    except UnicodeDecodeError as exc:
        raise JSONStreamError(
            f"Truncated UTF-8 sequence at EOF: {exc}",
            line=1,
            col=1,
            char_offset=char_offset + exc.start,
            record_index=0,
            source=source,
        ) from exc
    if tail:
        yield tail


def iter_json_array_stream(
    byte_chunks: Iterator[bytes],
    *,
    source: str = "<stream>",
) -> Iterator[dict[str, Any]]:
    """Incrementally parse a strict JSON array ([{...}, ...]) in constant memory.

    Requires opening '[' and matching closing ']'; raises JSONStreamError with line/col on truncation.
    """
    decoder = json.JSONDecoder()
    buf = ""
    line = 1
    col = 1
    char_offset = 0
    record_index = 0
    state = "before_open"  # before_open -> expect_item_or_end -> expect_comma_or_end -> closed

    def _consume_prefix(n: int) -> None:
        nonlocal buf, line, col, char_offset
        if n <= 0:
            return
        line, col, char_offset = _advance_location(buf[:n], line, col, char_offset)
        buf = buf[n:]

    def _step(eof: bool) -> list[dict[str, Any]]:
        nonlocal state, record_index
        out: list[dict[str, Any]] = []
        pos = 0
        length = len(buf)

        def _err_pos_loc(p: int) -> tuple[int, int, int]:
            return _advance_location(buf[:p], line, col, char_offset)

        while pos < length:
            ws_start = pos
            while pos < length and buf[pos] in " \t\r\n":
                pos += 1
            if pos >= length:
                break

            ch = buf[pos]
            if state == "before_open":
                if ch != "[":
                    el, ec, eo = _err_pos_loc(pos)
                    raise JSONStreamError(
                        f"Expected '[' to start JSON array, found {ch!r}",
                        line=el,
                        col=ec,
                        char_offset=eo,
                        record_index=record_index,
                        source=source,
                    )
                state = "expect_item_or_end"
                pos += 1
                continue

            if state == "expect_item_or_end":
                if ch == "]":
                    if record_index > 0:
                        el, ec, eo = _err_pos_loc(pos)
                        raise JSONStreamError(
                            "Trailing comma before closing ']' in JSON array",
                            line=el,
                            col=ec,
                            char_offset=eo,
                            record_index=record_index,
                            source=source,
                        )
                    state = "closed"
                    pos += 1
                    continue
                if ch == ",":
                    el, ec, eo = _err_pos_loc(pos)
                    raise JSONStreamError(
                        "Unexpected ',' in JSON array",
                        line=el,
                        col=ec,
                        char_offset=eo,
                        record_index=record_index,
                        source=source,
                    )
                try:
                    obj, end = decoder.raw_decode(buf, pos)
                except json.JSONDecodeError as exc:
                    if not eof and (len(buf) - pos) <= _MAX_STREAM_BUFFER_CHARS:
                        pos = ws_start
                        break
                    el, ec, eo = _err_pos_loc(exc.pos)
                    raise JSONStreamError(
                        f"Invalid JSON object ({exc.msg})",
                        line=el,
                        col=ec,
                        char_offset=eo,
                        record_index=record_index,
                        source=source,
                    ) from exc

                if not isinstance(obj, dict):
                    el, ec, eo = _err_pos_loc(pos)
                    raise JSONStreamError(
                        f"Expected JSON object in array, got {type(obj).__name__}",
                        line=el,
                        col=ec,
                        char_offset=eo,
                        record_index=record_index,
                        source=source,
                    )
                out.append(obj)
                record_index += 1
                pos = end
                state = "expect_comma_or_end"
                continue

            if state == "expect_comma_or_end":
                if ch == ",":
                    state = "expect_item_or_end"
                    pos += 1
                    continue
                if ch == "]":
                    state = "closed"
                    pos += 1
                    continue
                el, ec, eo = _err_pos_loc(pos)
                raise JSONStreamError(
                    f"Expected ',' or ']' after object, found {ch!r}",
                    line=el,
                    col=ec,
                    char_offset=eo,
                    record_index=record_index,
                    source=source,
                )

            if state == "closed":
                el, ec, eo = _err_pos_loc(pos)
                raise JSONStreamError(
                    f"Unexpected trailing content after closing ']': {ch!r}",
                    line=el,
                    col=ec,
                    char_offset=eo,
                    record_index=record_index,
                    source=source,
                )

        _consume_prefix(pos)
        return out

    for piece in _iter_decoded_text(byte_chunks, source=source):
        buf += piece
        for item in _step(eof=False):
            yield item

    for item in _step(eof=True):
        yield item

    if state in ("expect_item_or_end", "expect_comma_or_end"):
        raise JSONStreamError(
            "Incomplete JSON array: unexpected EOF before closing ']'",
            line=line,
            col=col,
            char_offset=char_offset,
            record_index=record_index,
            source=source,
        )


def iter_jsonl_stream(
    byte_chunks: Iterator[bytes],
    *,
    source: str = "<stream>",
) -> Iterator[dict[str, Any]]:
    """Incrementally parse strict newline-delimited JSON objects (JSONL) in constant memory."""
    line_num = 0
    char_offset = 0
    record_index = 0
    buf = ""

    def _parse_line(raw_line: str, current_line_num: int, line_start_offset: int) -> dict[str, Any] | None:
        nonlocal record_index
        stripped = raw_line.strip()
        if not stripped:
            return None
        try:
            obj = json.loads(stripped)
        except json.JSONDecodeError as exc:
            lead_ws = len(raw_line) - len(raw_line.lstrip(" \t\r"))
            raise JSONStreamError(
                f"Invalid JSONL record ({exc.msg})",
                line=current_line_num,
                col=lead_ws + exc.colno,
                char_offset=line_start_offset + lead_ws + exc.pos,
                record_index=record_index,
                source=source,
            ) from exc
        if not isinstance(obj, dict):
            lead_ws = len(raw_line) - len(raw_line.lstrip(" \t\r"))
            raise JSONStreamError(
                f"Expected JSON object on JSONL line, got {type(obj).__name__}",
                line=current_line_num,
                col=lead_ws + 1,
                char_offset=line_start_offset + lead_ws,
                record_index=record_index,
                source=source,
            )
        record_index += 1
        return obj

    for piece in _iter_decoded_text(byte_chunks, source=source):
        buf += piece
        while "\n" in buf:
            raw_line, buf = buf.split("\n", 1)
            line_num += 1
            rec = _parse_line(raw_line, line_num, char_offset)
            char_offset += len(raw_line) + 1
            if rec is not None:
                yield rec

    if buf:
        line_num += 1
        rec = _parse_line(buf, line_num, char_offset)
        if rec is not None:
            yield rec


def iter_json_stream(
    byte_chunks: Iterator[bytes],
    fmt: str = "auto",
    *,
    source: str = "<stream>",
) -> Iterator[dict[str, Any]]:
    """Incrementally parse a strict JSON array or JSONL stream without loading everything into memory."""
    if fmt == "json":
        yield from iter_json_array_stream(byte_chunks, source=source)
        return
    if fmt == "jsonl":
        yield from iter_jsonl_stream(byte_chunks, source=source)
        return
    if fmt != "auto":
        raise ValueError(f"Unsupported format {fmt!r}; expected 'auto', 'json', or 'jsonl'.")

    # Peek at the first non-whitespace byte/char cleanly via replay buffer, then hand off chunks.
    it = iter(byte_chunks)
    prefix_chunks: list[bytes] = []
    detected: str | None = None
    utf8_decoder = codecs.getincrementaldecoder("utf-8")("strict")
    decoded_prefix = ""

    for chunk in it:
        if not chunk:
            continue
        prefix_chunks.append(chunk)
        decoded_prefix += utf8_decoder.decode(chunk, final=False)
        stripped = decoded_prefix.lstrip("\ufeff \t\r\n")
        if stripped:
            detected = "json" if stripped[0] == "[" else "jsonl"
            break

    if detected is None:
        decoded_prefix += utf8_decoder.decode(b"", final=True)
        stripped = decoded_prefix.lstrip("\ufeff \t\r\n")
        if not stripped:
            return
        detected = "json" if stripped[0] == "[" else "jsonl"

    def _replay() -> Iterator[bytes]:
        yield from prefix_chunks
        yield from it

    if detected == "json":
        yield from iter_json_array_stream(_replay(), source=source)
    else:
        yield from iter_jsonl_stream(_replay(), source=source)


def iter_local_records(
    input_path: Path,
    chunk_size: int = 1024 * 1024,
    fmt: str = "auto",
) -> Iterator[dict[str, Any]]:
    """Yield raw JSON records from a local .json or .jsonl file in constant memory."""
    with input_path.open("rb") as f:
        def _chunks() -> Iterator[bytes]:
            while data := f.read(chunk_size):
                yield data

        yield from iter_json_stream(_chunks(), fmt=fmt, source=str(input_path))


def iter_s3_records(
    bucket: str,
    key: str,
    chunk_size: int = 1024 * 1024,
    fmt: str = "auto",
    s3_client: Any = None,
) -> Iterator[dict[str, Any]]:
    """Stream raw JSON records directly from R2/S3 object storage in constant memory."""
    s3 = s3_client if s3_client is not None else get_s3_client()
    obj = s3.get_object(Bucket=bucket, Key=key)
    body = obj["Body"]
    try:
        yield from iter_json_stream(
            body.iter_chunks(chunk_size=chunk_size),
            fmt=fmt,
            source=f"s3://{bucket}/{key}",
        )
    finally:
        close_fn = getattr(body, "close", None)
        if callable(close_fn):
            close_fn()


def _to_python_json_safe(value: Any) -> Any:
    """Recursively convert Url/datetime while preserving exact Decimal values."""
    if isinstance(value, Decimal):
        return value
    if isinstance(value, datetime):
        return value.isoformat().replace("+00:00", "Z")
    if isinstance(value, AnyUrl):
        return str(value)
    if isinstance(value, dict):
        return {k: _to_python_json_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_to_python_json_safe(v) for v in value]
    return value


def compute_content_hash(record: dict[str, Any]) -> str:
    """Compute a deterministic SHA-256 hash excluding extraction metadata."""
    payload = {
        k: v
        for k, v in record.items()
        if k not in ("extracted_at", "extraction_version", "content_hash")
    }
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, ensure_ascii=False, default=str).encode("utf-8")
    ).hexdigest()


def build_image_storage_url(image_s3_key: str | None, public_base_url: str | None = None) -> str | None:
    """Build public object-storage URL from R2_PUBLIC_BASE_URL + URL-encoded image_s3_key."""
    base = (public_base_url if public_base_url is not None else os.getenv("R2_PUBLIC_BASE_URL", "")).strip()
    if not image_s3_key or not base:
        return None
    encoded_key = quote(image_s3_key.lstrip("/"), safe="/")
    return f"{base.rstrip('/')}/{encoded_key}"


def normalize_record(
    raw: dict[str, Any],
    s3_image_prefix: str | None = None,
    verified_image_keys: set[str] | None = None,
    public_base_url: str | None = None,
) -> dict[str, Any]:
    """Validate and normalize one raw Tata 1mg record, omitting empty fields and preserving extras.

    `image_s3_key` and `image_storage_url` are only set when `verified_image_keys` is provided
    and confirms the image object actually exists in object storage.
    """
    model = NormalizedMedicine.model_validate(raw)
    # repartition already put the real R2 image key on the record (image_key); use it when R2 confirms it exists.
    record_image_key = str(raw.get("image_key") or "").strip()
    if s3_image_prefix and verified_image_keys is not None and record_image_key and record_image_key in verified_image_keys:
        model.image_s3_key = record_image_key
        model.image_storage_url = build_image_storage_url(record_image_key, public_base_url)
    elif s3_image_prefix and model.product_image_url and verified_image_keys is not None:
        ext = Path(str(model.product_image_url).split("?")[0]).suffix.lower()
        if ext not in (".jpg", ".jpeg", ".png", ".webp"):
            ext = ".jpg"
        candidate_key = f"{s3_image_prefix.rstrip('/')}/{model.medicine_id}{ext}"
        if candidate_key in verified_image_keys:
            model.image_s3_key = candidate_key
            model.image_storage_url = build_image_storage_url(candidate_key, public_base_url)
        else:
            model.image_s3_key = None
            model.image_storage_url = None
    elif verified_image_keys is not None:
        model.image_s3_key = None
        model.image_storage_url = None

    dumped = _to_python_json_safe(model.model_dump(mode="python", exclude_none=True))
    dumped.pop("image_key", None)  # already stored as image_s3_key / image_storage_url
    dumped.pop("r2_image_url", None)
    cleaned = prune_empty(dumped)
    cleaned["content_hash"] = compute_content_hash(cleaned)
    return cleaned


def run_pipeline(
    input_path: Path | None,
    s3_bucket: str | None,
    s3_key: str | None,
    output_path: Path,
    errors_path: Path,
    fmt: str,
    s3_image_prefix: str | None,
    s3_out_key: str | None,
    input_fmt: str = "auto",
    public_base_url: str | None = None,
) -> dict[str, int]:
    """Stream raw records, validate/normalize via Pydantic, and write Silver JSON/JSONL + error report."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    errors_path.parent.mkdir(parents=True, exist_ok=True)

    if s3_bucket and s3_key:
        stream = iter_s3_records(s3_bucket, s3_key, fmt=input_fmt)
    elif input_path and input_path.exists():
        stream = iter_local_records(input_path, fmt=input_fmt)
    else:
        raise FileNotFoundError("Provide an existing --input file or --s3-bucket + --s3-key.")

    verified_image_keys: set[str] | None = None
    if s3_bucket and s3_image_prefix:
        verified_image_keys = list_existing_keys(get_s3_client(), s3_bucket, s3_image_prefix)

    ok_count = 0
    err_count = 0

    with (
        output_path.open("w", encoding="utf-8") as out_f,
        errors_path.open("a", encoding="utf-8") as err_f,
    ):
        if fmt == "json":
            out_f.write("[\n")
        first_written = True

        for record_idx, raw in enumerate(stream):
            try:
                norm = normalize_record(
                    raw,
                    s3_image_prefix=s3_image_prefix,
                    verified_image_keys=verified_image_keys,
                    public_base_url=public_base_url,
                )
            except ValidationError as exc:
                err_count += 1
                err_f.write(
                    json.dumps(
                        {
                            "record_index": record_idx,
                            "medicine_id": raw.get("medicine_id"),
                            "source_url": raw.get("source_url"),
                            "errors": exc.errors(),
                        },
                        ensure_ascii=False,
                        default=str,
                    )
                    + "\n"
                )
                continue

            line = json.dumps(norm, ensure_ascii=False, default=str)
            if fmt == "jsonl":
                out_f.write(line + "\n")
            else:
                if not first_written:
                    out_f.write(",\n")
                out_f.write(line)
                first_written = False

            ok_count += 1

        if fmt == "json":
            out_f.write("\n]\n" if not first_written else "]\n")

    if s3_out_key and s3_bucket:
        upload_file_to_s3(output_path, s3_bucket, s3_out_key)

    if err_count > 0:
        logger.warning("Silver normalization completed with %d validation errors (ok=%d)", err_count, ok_count)
    else:
        logger.info("Silver normalization complete: normalized=%d, errors=0", ok_count)
    return {"normalized": ok_count, "errors": err_count}


def main() -> None:
    """CLI entry point for Silver-layer parsing, normalization, and validation (no Postgres load)."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Normalize raw Tata 1mg JSON/JSONL using Pydantic.")
    parser.add_argument("--input", type=Path, default=Path("output/1mg_data.json"))
    parser.add_argument("--input-format", choices=("auto", "json", "jsonl"), default="auto")
    parser.add_argument("--s3-bucket", default=os.getenv("R2_BUCKET_NAME") or os.getenv("S3_BUCKET_NAME"))
    parser.add_argument("--s3-key", default=None, help="Raw R2/S3 key to stream instead of --input.")
    parser.add_argument("--output", type=Path, default=Path("output/1mg_normalized.json"))
    parser.add_argument("--errors", type=Path, default=Path("output/normalize_errors.jsonl"))
    parser.add_argument("--format", choices=("json", "jsonl"), default="json")
    parser.add_argument("--s3-image-prefix", default=None, help="Optional R2 image prefix to verify uploaded image_s3_key.")
    parser.add_argument("--s3-out-key", default=None, help="Optional R2 key to upload normalized output.")
    args = parser.parse_args()

    stats = run_pipeline(
        input_path=args.input,
        s3_bucket=args.s3_bucket,
        s3_key=args.s3_key,
        output_path=args.output,
        errors_path=args.errors,
        fmt=args.format,
        s3_image_prefix=args.s3_image_prefix,
        s3_out_key=args.s3_out_key,
        input_fmt=args.input_format,
    )
    logger.info("Done: normalized=%s | errors=%s | output=%s", stats["normalized"], stats["errors"], args.output)


if __name__ == "__main__":
    main()
