"""Pydantic v2 validators for candidates, ingredients, interactions, clinical regimen checks, formulary, and cache invalidation."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import Field, field_validator, model_validator

from app.validators.common import (
    BaseValidatorModel,
    PartyRoleLiteral,
    bounded_text,
    opt_str,
    parse_sources_input,
    required_id,
    validate_numeric_str,
    validate_uuid_str,
)


class CompositionCandidatesInput(BaseValidatorModel):
    identifier: str
    policy: Literal["strict_clinical_drug", "same_ingredient_and_form", "same_ingredients"] | None = None
    limit: int = Field(default=25, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("identifier", mode="before")
    @classmethod
    def _check_id(cls, v: str) -> str:
        return required_id(v, "presentation_id", 200)


class ListSearchInput(BaseValidatorModel):
    q: str | None = None
    limit: int = Field(default=25, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("q", mode="before")
    @classmethod
    def _check_q(cls, v: str | None) -> str | None:
        return bounded_text(v, 200)


class IngredientMedicinesInput(BaseValidatorModel):
    ingredient_identifier: str
    strength: str | None = None
    min_strength: str | None = None
    max_strength: str | None = None
    lt_strength: str | None = None
    gt_strength: str | None = None
    unit: str | None = None
    sources: list[str] = Field(default_factory=list)
    limit: int = Field(default=25, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("ingredient_identifier", mode="before")
    @classmethod
    def _check_ing(cls, v: str) -> str:
        return required_id(v, "ingredient_identifier", 200)

    @field_validator("strength", "min_strength", "max_strength", "lt_strength", "gt_strength", mode="before")
    @classmethod
    def _check_num(cls, v: str | None) -> str | None:
        return validate_numeric_str(v)

    @field_validator("unit", mode="before")
    @classmethod
    def _check_unit(cls, v: str | None) -> str | None:
        return bounded_text(v, 40)

    @field_validator("sources", mode="before")
    @classmethod
    def _clean_sources(cls, v: Any) -> list[str]:
        return parse_sources_input(v)

    @model_validator(mode="after")
    def _check_bounds(self) -> "IngredientMedicinesInput":
        if self.min_strength and self.max_strength and float(self.min_strength) > float(self.max_strength):
            raise ValueError("min_strength must be less than or equal to max_strength")
        return self


class IngredientInteractionsInput(BaseValidatorModel):
    ingredient_a: str
    ingredient_b: str | None = None
    limit: int = Field(default=25, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("ingredient_a", mode="before")
    @classmethod
    def _check_a(cls, v: str) -> str:
        return required_id(v, "ingredient_a", 200)

    @field_validator("ingredient_b", mode="before")
    @classmethod
    def _check_b(cls, v: str | None) -> str | None:
        return bounded_text(v, 200)


class RegimenCheckInput(BaseValidatorModel):
    presentation_ids: list[str] = Field(default_factory=list)
    clinical_drug_ids: list[str] = Field(default_factory=list)
    ingredient_ids: list[str] = Field(default_factory=list)
    patient_flags: list[str] = Field(default_factory=list)

    @field_validator("presentation_ids", "clinical_drug_ids", "ingredient_ids", mode="before")
    @classmethod
    def _check_uuids(cls, v: Any) -> list[str]:
        return [validate_uuid_str(str(x), "regimen UUID") for x in (v or [])]

    @field_validator("patient_flags", mode="before")
    @classmethod
    def _clean_flags(cls, v: Any) -> list[str]:
        out: list[str] = []
        for raw in v or []:
            s = bounded_text(str(raw), 50)
            if s:
                out.append(s.lower())
        return out

    @model_validator(mode="after")
    def _check_non_empty(self) -> "RegimenCheckInput":
        total = len(self.presentation_ids) + len(self.clinical_drug_ids) + len(self.ingredient_ids)
        if total < 1:
            raise ValueError("Provide at least one presentation_id, clinical_drug_id, or ingredient_id")
        if total > 30:
            raise ValueError("Regimen safety check supports up to 30 medicines/ingredients per request")
        return self


class ListPartiesInput(BaseValidatorModel):
    role: PartyRoleLiteral | None = None
    q: str | None = None
    limit: int = Field(default=25, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("role", mode="before")
    @classmethod
    def _clean_role(cls, v: str | None) -> str | None:
        return opt_str(v)

    @field_validator("q", mode="before")
    @classmethod
    def _clean_q(cls, v: str | None) -> str | None:
        return bounded_text(v, 200)


class PartyMedicinesInput(BaseValidatorModel):
    party_name: str
    role: PartyRoleLiteral | None = None
    sources: list[str] = Field(default_factory=list)
    limit: int = Field(default=25, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("party_name", mode="before")
    @classmethod
    def _clean_party(cls, v: str) -> str:
        return required_id(v, "party_name", 200)

    @field_validator("role", mode="before")
    @classmethod
    def _clean_role(cls, v: str | None) -> str | None:
        return opt_str(v)

    @field_validator("sources", mode="before")
    @classmethod
    def _clean_sources(cls, v: Any) -> list[str]:
        return parse_sources_input(v)


class SearchDrugInteractionsInput(BaseValidatorModel):
    drug: str | None = None
    severity: str | None = None
    limit: int = Field(default=25, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("drug", "severity", mode="before")
    @classmethod
    def _clean(cls, v: str | None) -> str | None:
        return bounded_text(v, 200)


class SearchSafetyInteractionsInput(BaseValidatorModel):
    interaction_type: str | None = None
    status: str | None = None
    limit: int = Field(default=25, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("interaction_type", "status", mode="before")
    @classmethod
    def _clean(cls, v: str | None) -> str | None:
        return bounded_text(v, 200)


class HospitalFormularyInput(BaseValidatorModel):
    q: str | None = None
    availability_status: str | None = None
    limit: int = Field(default=25, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("q", "availability_status", mode="before")
    @classmethod
    def _clean(cls, v: str | None) -> str | None:
        return bounded_text(v, 200)


class CacheInvalidateInput(BaseValidatorModel):
    scope: Literal["catalog", "tenant", "source"]
    target_id: str | None = None

    @model_validator(mode="after")
    def _check_target(self) -> "CacheInvalidateInput":
        if self.scope in ("tenant", "source"):
            if not self.target_id:
                raise ValueError(f"target_id UUID is required when scope='{self.scope}'")
            self.target_id = validate_uuid_str(self.target_id, "target_id")
        return self


class RelationshipListInput(BaseValidatorModel):
    identifier: str
    relationship_types: list[str] = Field(default_factory=list)
    limit: int = Field(default=25, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("identifier", mode="before")
    @classmethod
    def _check_id(cls, v: str) -> str:
        return required_id(v, "presentation_id", 200)

    @field_validator("relationship_types", mode="before")
    @classmethod
    def _clean_types(cls, v: Any) -> list[str]:
        if v is None:
            return []
        tokens: list[str] = []
        items = v if isinstance(v, (list, tuple, set)) else [v]
        for entry in items:
            for part in str(entry or "").split(","):
                code = part.strip().upper()
                if code and code not in tokens:
                    tokens.append(code)
        if len(tokens) > 20:
            raise ValueError("At most 20 relationship types may be requested")
        return tokens
