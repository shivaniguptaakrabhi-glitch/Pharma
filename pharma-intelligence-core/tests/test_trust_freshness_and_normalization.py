"""Exhaustive unit tests for trust/freshness annotations, cursor encoding, unit normalization, and serialization."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import uuid

import pytest

from pharma_core.errors import ValidationError
from pharma_core.normalization import (
    clamp_pagination,
    decode_cursor,
    encode_cursor,
    escape_like,
    mass_unit_factor_to_mg,
    normalize_strength_unit,
    parse_search_query,
    parse_uuid_or_none,
    string_similarity,
    to_json_safe,
    to_mg,
)
from pharma_core.trust_freshness import annotate_collection, annotate_trust_metadata


def test_trust_and_freshness_annotations() -> None:
    now = datetime.now(timezone.utc)
    fresh_iso = (now + timedelta(minutes=20)).isoformat()
    expired_iso = (now - timedelta(minutes=5)).isoformat()

    item_ok = annotate_trust_metadata(
        {
            "presentation_id": "p1",
            "abdm_generic_sctid": "372665008000000001",
            "source_code": "tata_1mg",
            "offer_id": "o1",
            "fresh_until": fresh_iso,
            "hospital_formulary_id": "hf1",
            "snomed_is_active": True,
            "crosswalk_confidence": Decimal("0.9800"),
            "crosswalk_verification_status": "approved",
            "crosswalk_match_method": "deterministic_rule",
        }
    )
    assert item_ok["trust_summary"]["confidence_score"] == 0.98
    assert item_ok["trust_summary"]["freshness_status"] == "fresh"
    assert item_ok["trust_summary"]["terminology_warning"] is None
    assert item_ok["trust_summary"]["sources_agreeing"] == ["abdm", "tata_1mg", "hospital_formulary"]

    item_warn = annotate_trust_metadata(
        {
            "presentation_id": "p2",
            "snomed_is_active": False,
            "offer_id": "o2",
            "fresh_until": expired_iso,
        }
    )
    assert item_warn["trust_summary"]["snomed_active"] is False
    assert "inactive" in item_warn["trust_summary"]["terminology_warning"].lower()
    assert item_warn["trust_summary"]["freshness_status"] == "expired"

    coll = annotate_collection({"items": [{"presentation_id": "p3"}]})
    assert coll["items"][0]["trust_summary"]["freshness_status"] == "no_commercial_offer"


def test_cursors_pagination_units_and_query_parser() -> None:
    uid = str(uuid.uuid4())
    tok = encode_cursor("Dolo 650", uid)
    assert decode_cursor(tok) == ("Dolo 650", uid)

    with pytest.raises(ValidationError):
        decode_cursor("not-valid-base64!")

    assert clamp_pagination(500, -5) == (100, 0)
    assert parse_uuid_or_none(uid) == uid
    assert parse_uuid_or_none("bad") is None

    assert normalize_strength_unit("µg") == "mcg"
    assert normalize_strength_unit("I.U.") == "iu"
    assert normalize_strength_unit("mg / ml") == "mg/ml"
    assert mass_unit_factor_to_mg("kg") == Decimal("1000000")
    assert mass_unit_factor_to_mg("ml") is None
    assert to_mg("0.25", "g") == Decimal("250.00")

    q = parse_search_query("Augmentin 625mg tabs")
    assert q.name_text == "augmentin"
    assert q.strength_mg == Decimal("625")
    assert q.dosage_form_hint == "tablet"

    assert string_similarity("Paracetamol", "Paracetamol") == 1.0
    assert string_similarity("", "abc") == 0.0
    assert escape_like("100%_test\\x") == "100\\%\\_test\\\\x"

    safe = to_json_safe({"id": uuid.UUID(uid), "price": Decimal("12.50"), "tags": ("a", "b")})
    assert safe == {"id": uid, "price": "12.50", "tags": ["a", "b"]}
