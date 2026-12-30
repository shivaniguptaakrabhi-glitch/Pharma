"""Crosswalk trust scoring, SNOMED release governance, and offer freshness evaluation."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any


def _compute_freshness_status(fresh_until: Any) -> str:
    if not fresh_until:
        return "unbounded"
    try:
        dt = datetime.fromisoformat(str(fresh_until).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return "fresh" if dt > datetime.now(timezone.utc) else "expired"
    except ValueError:
        return "unknown"


def annotate_trust_metadata(item: dict[str, Any]) -> dict[str, Any]:
    """Attach trust_summary, SNOMED release governance metadata, and offer freshness status."""
    if not isinstance(item, dict) or item.get("trust_summary"):
        return item

    snomed_active = item.get("snomed_is_active")
    cw_conf = item.get("crosswalk_confidence")
    cw_status = item.get("crosswalk_verification_status")
    cw_method = item.get("crosswalk_match_method")

    sources_agreeing: list[str] = []
    if item.get("abdm_generic_sctid"):
        sources_agreeing.append("abdm")
    if item.get("source_code") and str(item["source_code"]) not in sources_agreeing:
        sources_agreeing.append(str(item["source_code"]))
    if item.get("hospital_formulary_id"):
        sources_agreeing.append("hospital_formulary")

    if cw_conf is not None:
        confidence: float | None = round(min(1.0, max(0.0, float(cw_conf))), 4)
    else:
        confidence = None

    terminology_warning = None
    if snomed_active is False:
        terminology_warning = "Mapped SNOMED concept is marked inactive in current release metadata."

    has_offer = bool(item.get("offer_id"))
    freshness_status = _compute_freshness_status(item.get("fresh_until")) if has_offer else "no_commercial_offer"

    source_ids: dict[str, str] = {}
    if item.get("legacy_medicine_id"):
        source_ids["tata_1mg_id"] = str(item["legacy_medicine_id"])
    if item.get("abdm_generic_sctid"):
        source_ids["abdm_generic_sctid"] = str(item["abdm_generic_sctid"])
    if item.get("abdm_brand_sctid"):
        source_ids["abdm_brand_sctid"] = str(item["abdm_brand_sctid"])
    if item.get("dosage_form_sctid"):
        source_ids["snomed_dose_form_sctid"] = str(item["dosage_form_sctid"])
    if item.get("hospital_local_drug_code"):
        source_ids["hospital_local_drug_code"] = str(item["hospital_local_drug_code"])
    if item.get("gtin_ean"):
        source_ids["gtin_ean"] = str(item["gtin_ean"])

    if cw_method == "source_self_presentation":
        mapping_scope = "source_catalogue_only"
    elif cw_status in ("auto_approved", "approved") and item.get("abdm_generic_sctid"):
        mapping_scope = "verified_crosswalk"
    else:
        mapping_scope = "unverified_crosswalk"

    enriched = dict(item)
    enriched["source_ids"] = source_ids
    enriched["trust_summary"] = {
        "confidence_score": confidence,
        "verification_status": cw_status or "unverified",
        "match_method": cw_method or item.get("match_reason") or "direct_record",
        "mapping_scope": mapping_scope,
        "sources_agreeing": sources_agreeing,
        "snomed_active": None if snomed_active is None else bool(snomed_active),
        "terminology_warning": terminology_warning,
        "terminology_release": {
            "edition": item.get("snomed_edition"),
            "release_version": item.get("snomed_release_version"),
            "effective_time": item.get("snomed_effective_time"),
            "is_active": None if snomed_active is None else bool(snomed_active),
        },
        "freshness_status": freshness_status,
        "offer_verification_status": item.get("verification_status") if has_offer else None,
        "offer_last_verified_at": item.get("last_verified_at") if has_offer else None,
    }
    return enriched


def annotate_collection(payload: dict[str, Any]) -> dict[str, Any]:
    out = dict(payload)
    for key in (
        "items",
        "alternatives",
        "form_variants",
        "brand_family_siblings",
        "same_clinical_composition",
        "pack_variants",
        "strength_alternatives",
    ):
        val = out.get(key)
        if isinstance(val, list):
            out[key] = [annotate_trust_metadata(item) for item in val]
    return out
