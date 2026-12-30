"""Pydantic v2 validators for medicine presentation search, composition search, delta sync, batch, and child endpoints."""

from __future__ import annotations

from typing import Any
from pydantic import Field, field_validator, model_validator

from app.validators.common import (
    BaseValidatorModel,
    bounded_text,
    parse_sources_input,
    required_id,
    validate_iso_ts,
    validate_numeric_str,
    validate_uuid_str,
)


class SearchMedicinesInput(BaseValidatorModel):
    q: str | None = None
    dosage_form: str | None = None
    availability_status: str | None = None
    prescription_required: bool | None = None
    sources: list[str] = Field(default_factory=list)
    include_abdm_live: bool | None = None
    limit: int = Field(default=10, ge=1, le=100)
    offset: int = Field(default=0, ge=0)
    cursor: str | None = None

    @field_validator("q", "dosage_form", "availability_status", mode="before")
    @classmethod
    def _clean_text(cls, v: str | None) -> str | None:
        return bounded_text(v, 200)

    @field_validator("sources", mode="before")
    @classmethod
    def _clean_sources(cls, v: Any) -> list[str]:
        return parse_sources_input(v)

    @field_validator("cursor", mode="before")
    @classmethod
    def _clean_cursor(cls, v: str | None) -> str | None:
        return bounded_text(v, 512)


class CompositionIngredientItem(BaseValidatorModel):
    identifier: str
    strength_mg: float | None = Field(default=None, gt=0)
    strength_value: float | None = Field(default=None, gt=0)
    strength_unit: str | None = None
    denominator_value: float | None = Field(default=None, gt=0)
    denominator_unit: str | None = None

    @field_validator("identifier", mode="before")
    @classmethod
    def _clean_ident(cls, v: str) -> str:
        return required_id(v, "ingredient identifier", 200)

    @field_validator("strength_mg", "strength_value", "denominator_value", mode="before")
    @classmethod
    def _clean_strength(cls, v: Any) -> Any:
        if v is None or v == "":
            return None
        validate_numeric_str(str(v))
        return v

    @field_validator("strength_unit", "denominator_unit", mode="before")
    @classmethod
    def _clean_units(cls, v: str | None) -> str | None:
        return bounded_text(v, 32)

    @model_validator(mode="after")
    def _validate_concentration_fields(self) -> "CompositionIngredientItem":
        if self.strength_unit is not None and self.strength_value is None:
            raise ValueError("strength_value is required when strength_unit is provided.")
        if self.denominator_value is not None and self.denominator_unit is None:
            raise ValueError("denominator_unit is required when denominator_value is provided.")
        if self.denominator_unit is not None and self.strength_value is None and self.strength_mg is None:
            raise ValueError("strength_value or strength_mg is required when denominator_unit is provided.")
        return self


class CompositionSearchInput(BaseValidatorModel):
    ingredients: list[CompositionIngredientItem] = Field(..., min_length=1, max_length=15)
    exact_match: bool = True
    dosage_form: str | None = None
    sources: list[str] = Field(default_factory=list)
    limit: int = Field(default=25, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("dosage_form", mode="before")
    @classmethod
    def _clean_form(cls, v: str | None) -> str | None:
        return bounded_text(v, 100)

    @field_validator("sources", mode="before")
    @classmethod
    def _clean_sources(cls, v: Any) -> list[str]:
        return parse_sources_input(v)


class UpdatedSinceInput(BaseValidatorModel):
    since: str
    limit: int = Field(default=50, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("since", mode="before")
    @classmethod
    def _check_since(cls, v: str) -> str:
        return validate_iso_ts(v)


class MedicineIdentifierInput(BaseValidatorModel):
    identifier: str
    include_abdm_live: bool | None = None

    @field_validator("identifier", mode="before")
    @classmethod
    def _check_id(cls, v: str) -> str:
        return required_id(v, "presentation_id", 200)


class NomenclatureLookupInput(BaseValidatorModel):
    identifier: str
    include_abdm_live: bool | None = None

    @field_validator("identifier", mode="before")
    @classmethod
    def _check_id(cls, v: str) -> str:
        return required_id(v, "presentation_id", 200)


class BatchGetMedicinesInput(BaseValidatorModel):
    presentation_ids: list[str] = Field(default_factory=list)
    legacy_medicine_ids: list[str] = Field(default_factory=list)

    @field_validator("presentation_ids", mode="before")
    @classmethod
    def _check_pres_ids(cls, v: list[str] | None) -> list[str]:
        return [validate_uuid_str(str(raw), "presentation_ids entry") for raw in (v or [])]

    @field_validator("legacy_medicine_ids", mode="before")
    @classmethod
    def _check_legacy_ids(cls, v: list[str] | None) -> list[str]:
        out: list[str] = []
        for raw in v or []:
            s = bounded_text(str(raw), 200)
            if not s:
                raise ValueError("legacy_medicine_ids entries must be non-empty")
            out.append(s)
        return out

    @model_validator(mode="after")
    def _check_total(self) -> "BatchGetMedicinesInput":
        total = len(self.presentation_ids) + len(self.legacy_medicine_ids)
        if total < 1:
            raise ValueError("Provide at least one presentation_id or legacy_medicine_id")
        if total > 100:
            raise ValueError("Total requested IDs must not exceed 100")
        return self


class MedicineChildInput(BaseValidatorModel):
    identifier: str
    limit: int = Field(default=50, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("identifier", mode="before")
    @classmethod
    def _check_id(cls, v: str) -> str:
        return required_id(v, "presentation_id", 200)


class MedicineSafetyInput(MedicineChildInput):
    interaction_type: str | None = None

    @field_validator("interaction_type", mode="before")
    @classmethod
    def _check_itype(cls, v: str | None) -> str | None:
        return bounded_text(v, 200)
