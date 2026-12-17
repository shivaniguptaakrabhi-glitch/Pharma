"""DLT schema contracts, explicit Postgres column types, nested child hints, and Silver loader errors."""

from __future__ import annotations

from typing import Any

import dlt

DEFAULT_MAX_ERROR_RATE = 0.05

SILVER_SCHEMA_CONTRACT = {
    "tables": "evolve",
    "columns": "evolve",
    "data_type": "freeze",
}


class SilverLockError(RuntimeError):
    """Raised when another Silver loader holds the advisory writer lock."""


class SilverLoadError(RuntimeError):
    """Base error for non-retryable Silver load failures carrying run stats metadata."""

    def __init__(self, message: str, *, stats: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.stats = dict(stats or {})


class SilverQualityGateError(SilverLoadError):
    """Raised when input has no records or validation error rate exceeds max_error_rate."""


class SilverReconciliationError(SilverLoadError):
    """Raised when Postgres/dlt row counts do not match submitted counts."""


EXPLICIT_COLUMNS: dict[str, dict[str, Any]] = {
    "medicine_id": {"data_type": "text"},
    "medicine_name": {"data_type": "text"},
    "generic_name": {"data_type": "text"},
    "brand_name": {"data_type": "text"},
    "medicine_type": {"data_type": "text"},
    "dosage_form": {"data_type": "text"},
    "strength": {"data_type": "text"},
    "route_of_administration": {"data_type": "text"},
    "salt_composition": {"data_type": "text"},
    "combination_type": {"data_type": "text"},
    "prescription_required": {"data_type": "bool"},
    "therapeutic_class": {"data_type": "text"},
    "drug_category": {"data_type": "text"},
    "dosage_unit": {"data_type": "text"},
    "habit_forming": {"data_type": "bool"},
    "introduction": {"data_type": "text"},
    "benefits": {"data_type": "text"},
    "description": {"data_type": "text"},
    "mechanism_of_action": {"data_type": "text"},
    "how_to_use": {"data_type": "text"},
    "if_miss": {"data_type": "text"},
    "overdose_information": {"data_type": "text"},
    "country_of_origin": {"data_type": "text"},
    "fact_box": {"data_type": "json"},
    "safety_advise": {"data_type": "json"},
    "alcohol_interaction": {"data_type": "json"},
    "pregnancy_interaction": {"data_type": "json"},
    "lactation_interaction": {"data_type": "json"},
    "driving_interaction": {"data_type": "json"},
    "kidney_interaction": {"data_type": "json"},
    "liver_interaction": {"data_type": "json"},
    "composition_per_unit": {"data_type": "text"},
    "packaging": {"data_type": "text"},
    "package": {"data_type": "text"},
    "pack_quantity": {"data_type": "decimal", "precision": 12, "scale": 4},
    "pack_unit": {"data_type": "text"},
    "packaging_type": {"data_type": "text"},
    "storage": {"data_type": "text"},
    "storage_temperature_min": {"data_type": "decimal", "precision": 12, "scale": 4},
    "storage_temperature_max": {"data_type": "decimal", "precision": 12, "scale": 4},
    "protect_from_light": {"data_type": "bool"},
    "protect_from_moisture": {"data_type": "bool"},
    "product_image_url": {"data_type": "text"},
    "image_s3_key": {"data_type": "text"},
    "image_storage_url": {"data_type": "text"},
    "local_image_path": {"data_type": "text"},
    "manufacturers": {"data_type": "text"},
    "manufacturer_id": {"data_type": "text"},
    "manufacturer_address": {"data_type": "text"},
    "manufacturer_pincode": {"data_type": "text"},
    "marketer_name": {"data_type": "text"},
    "marketer_address": {"data_type": "text"},
    "marketer_pincode": {"data_type": "text"},
    "mrp": {"data_type": "decimal", "precision": 12, "scale": 4},
    "price_currency": {"data_type": "text"},
    "price_per_unit": {"data_type": "decimal", "precision": 12, "scale": 4},
    "availability_status": {"data_type": "text"},
    "source_name": {"data_type": "text"},
    "source_url": {"data_type": "text"},
    "source_product_id": {"data_type": "text"},
    "source_last_updated": {"data_type": "timestamp"},
    "lastupdate": {"data_type": "timestamp"},
    "reviewed_by": {"data_type": "text"},
    "extracted_at": {"data_type": "timestamp"},
    "extraction_version": {"data_type": "text"},
    "content_hash": {"data_type": "text"},
}

NESTED_HINTS = {
    "ingredients": dlt.mark.make_nested_hints(
        columns={
            "ingredient_name": {"data_type": "text"},
            "ingredient_slug": {"data_type": "text"},
            "ingredient_strength_raw": {"data_type": "text"},
            "strength_value": {"data_type": "decimal", "precision": 12, "scale": 4},
            "strength_unit": {"data_type": "text"},
            "strength_mg": {"data_type": "decimal", "precision": 18, "scale": 6},
        }
    ),
    "drug_drug_interactions": dlt.mark.make_nested_hints(
        columns={
            "drug": {"data_type": "text"},
            "severity": {"data_type": "text"},
            "route": {"data_type": "text"},
            "effect": {"data_type": "text"},
            "advice": {"data_type": "text"},
        }
    ),
    "food_interactions": dlt.mark.make_nested_hints(
        columns={
            "factor": {"data_type": "text"},
            "severity": {"data_type": "text"},
            "effect": {"data_type": "text"},
            "advice": {"data_type": "text"},
        }
    ),
    "use_of": dlt.mark.make_nested_hints(columns={"value": {"data_type": "text"}}),
    "common_side_effect": dlt.mark.make_nested_hints(columns={"value": {"data_type": "text"}}),
    "warnings_and_precautions": dlt.mark.make_nested_hints(columns={"value": {"data_type": "text"}}),
    "product_images": dlt.mark.make_nested_hints(columns={"value": {"data_type": "text"}}),
}

QUARANTINE_COLUMNS: dict[str, dict[str, Any]] = {
    "quarantine_id": {"data_type": "text"},
    "medicine_id": {"data_type": "text"},
    "source_url": {"data_type": "text"},
    "source_key": {"data_type": "text"},
    "record_index": {"data_type": "bigint"},
    "raw_payload": {"data_type": "json"},
    "validation_errors": {"data_type": "json"},
    "failed_at": {"data_type": "timestamp"},
}
