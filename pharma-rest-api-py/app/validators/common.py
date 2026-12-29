"""Shared Pydantic v2 validation primitives for REST inputs."""

from __future__ import annotations

import math
from datetime import datetime
import re
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel

_SOURCE_CODE_RE = re.compile(r"^[a-z0-9_]{1,40}$")


def opt_str(v: str | None) -> str | None:
    if v is None:
        return None
    s = str(v).strip()
    return s or None


def bounded_text(v: str | None, max_len: int = 200) -> str | None:
    s = opt_str(v)
    if s is not None and len(s) > max_len:
        raise ValueError(f"Must not exceed {max_len} characters")
    return s


def required_id(v: str | None, field_name: str, max_len: int = 200) -> str:
    s = bounded_text(str(v or ""), max_len)
    if not s:
        raise ValueError(f"{field_name} is required")
    return s


def validate_uuid_str(v: str | None, field_name: str = "id") -> str:
    s = str(v or "").strip()
    try:
        return str(UUID(s))
    except ValueError as exc:
        raise ValueError(f"{field_name} must be a valid UUID") from exc


def validate_numeric_str(v: str | None) -> str | None:
    s = opt_str(v)
    if s is None:
        return None
    if len(s) > 40:
        raise ValueError("Numeric string exceeds 40 characters")
    try:
        n = float(s)
    except ValueError as exc:
        raise ValueError("Must be numeric") from exc
    if not math.isfinite(n):
        raise ValueError("Must be finite numeric")
    return s


def validate_iso_ts(v: str) -> str:
    s = str(v or "").strip()
    if not s:
        raise ValueError("ISO-8601 timestamp is required")
    iso_candidate = s[:-1] + "+00:00" if s.endswith("Z") else s
    try:
        datetime.fromisoformat(iso_candidate)
    except ValueError as exc:
        raise ValueError("Must be a valid ISO-8601 timestamp") from exc
    return s


def parse_sources_input(raw: Any) -> list[str]:
    """Parse comma-separated or list source selectors ('hospital', 'abdm', 'tata_1mg', 'abdm_live')."""
    if raw is None:
        return []
    tokens: list[str] = []
    items = raw if isinstance(raw, (list, tuple, set)) else [raw]
    for entry in items:
        for part in str(entry or "").split(","):
            code = part.strip().lower()
            if not code or code == "all":
                continue
            if not _SOURCE_CODE_RE.fullmatch(code):
                raise ValueError(f"Invalid source filter code: {part!r}")
            if code not in tokens:
                tokens.append(code)
    if len(tokens) > 20:
        raise ValueError("At most 20 source filters may be provided")
    return tokens


PartyRoleLiteral = Literal["manufacturer", "marketer"]


class BaseValidatorModel(BaseModel):
    pass
