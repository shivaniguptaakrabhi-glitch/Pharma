"""Pydantic v2 validators for clinical-drugs, prescribing CDS, substitutes, terminology, hospital ops, and audit routes."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import Field, field_validator, model_validator

from app.validators.common import (
    BaseValidatorModel,
    bounded_text,
    opt_str,
    parse_sources_input,
    required_id,
    validate_numeric_str,
    validate_uuid_str,
)

PolicyLiteral = Literal["strict_clinical_drug", "same_ingredient_and_form", "same_ingredients"]
CrosswalkStatusLiteral = Literal["auto_approved", "pending_review", "approved", "rejected"]
CrosswalkEntityLiteral = Literal["ingredient", "clinical_drug", "branded_drug", "presentation"]
AuditCategoryLiteral = Literal["ingest", "mapping", "override", "approval", "admin", "delete", "publish"]
AuditOpLiteral = Literal["INSERT", "UPDATE", "DELETE", "SUPERSEDE"]


def _parse_csv_tokens(raw: Any, *, lower: bool = True, max_items: int = 20) -> list[str]:
    if raw is None:
        return []
    out: list[str] = []
    items = raw if isinstance(raw, (list, tuple, set)) else [raw]
    for entry in items:
        for part in str(entry or "").split(","):
            tok = part.strip()
            tok = tok.lower() if lower else tok
            if tok and tok not in out:
                out.append(tok)
    if len(out) > max_items:
        raise ValueError(f"At most {max_items} items allowed")
    return out


class AutocompleteInput(BaseValidatorModel):
    q: str
    sources: list[str] = Field(default_factory=list)
    limit: int = Field(default=10, ge=1, le=25)

    @field_validator("q", mode="before")
    @classmethod
    def _clean_q(cls, v: str) -> str:
        return required_id(v, "q", 200)

    @field_validator("sources", mode="before")
    @classmethod
    def _clean_sources(cls, v: Any) -> list[str]:
        return parse_sources_input(v)


class SubstitutesInput(BaseValidatorModel):
    identifier: str
    policy: PolicyLiteral | None = None
    only_in_stock: bool = False
    limit: int = Field(default=25, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("identifier", mode="before")
    @classmethod
    def _check_id(cls, v: str) -> str:
        return required_id(v, "identifier", 200)


class BatchSubstitutesInput(BaseValidatorModel):
    identifiers: list[str] = Field(..., min_length=1, max_length=25)
    policy: PolicyLiteral | None = None
    only_in_stock: bool = False
    limit_per_medicine: int = Field(default=5, ge=1, le=20)

    @field_validator("identifiers", mode="before")
    @classmethod
    def _clean_ids(cls, v: list[str] | None) -> list[str]:
        return [required_id(str(raw), "identifiers entry", 200) for raw in (v or [])]


class ListClinicalDrugsInput(BaseValidatorModel):
    q: str | None = None
    dosage_form: str | None = None
    route: str | None = None
    release_characteristic: str | None = None
    ingredient_count: int | None = Field(default=None, ge=1, le=20)
    limit: int = Field(default=25, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("q", "dosage_form", "route", "release_characteristic", mode="before")
    @classmethod
    def _clean_text(cls, v: str | None) -> str | None:
        return bounded_text(v, 200)


class ClinicalDrugPresentationsInput(BaseValidatorModel):
    identifier: str
    sources: list[str] = Field(default_factory=list)
    limit: int = Field(default=25, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("identifier", mode="before")
    @classmethod
    def _check_id(cls, v: str) -> str:
        return required_id(v, "identifier", 200)

    @field_validator("sources", mode="before")
    @classmethod
    def _clean_sources(cls, v: Any) -> list[str]:
        return parse_sources_input(v)


class PrescriptionCheckInput(BaseValidatorModel):
    current_presentation_ids: list[str] = Field(default_factory=list)
    current_clinical_drug_ids: list[str] = Field(default_factory=list)
    current_ingredient_ids: list[str] = Field(default_factory=list)
    proposed_presentation_ids: list[str] = Field(default_factory=list)
    proposed_clinical_drug_ids: list[str] = Field(default_factory=list)
    proposed_ingredient_ids: list[str] = Field(default_factory=list)
    patient_flags: list[str] = Field(default_factory=list)
    allergy_ingredients: list[str] = Field(default_factory=list)
    include_ingredient_safety: bool = True

    @field_validator(
        "current_presentation_ids",
        "current_clinical_drug_ids",
        "current_ingredient_ids",
        "proposed_presentation_ids",
        "proposed_clinical_drug_ids",
        "proposed_ingredient_ids",
        mode="before",
    )
    @classmethod
    def _check_uuids(cls, v: list[str] | None) -> list[str]:
        return [validate_uuid_str(str(raw), "medicine UUID") for raw in (v or [])]

    @field_validator("patient_flags", "allergy_ingredients", mode="before")
    @classmethod
    def _clean_tags(cls, v: Any) -> list[str]:
        out = []
        for raw in v or []:
            s = bounded_text(str(raw), 100)
            if s:
                out.append(s)
        return out

    @model_validator(mode="after")
    def _check_total(self) -> "PrescriptionCheckInput":
        total = (
            len(self.current_presentation_ids)
            + len(self.current_clinical_drug_ids)
            + len(self.current_ingredient_ids)
            + len(self.proposed_presentation_ids)
            + len(self.proposed_clinical_drug_ids)
            + len(self.proposed_ingredient_ids)
        )
        if total < 1:
            raise ValueError("Provide at least one current or proposed medicine/ingredient ID")
        if total > 30:
            raise ValueError("At most 30 prescription items may be evaluated together")
        return self


class IdentifierLookupInput(BaseValidatorModel):
    identifier: str
    limit: int = Field(default=25, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("identifier", mode="before")
    @classmethod
    def _check_id(cls, v: str) -> str:
        return required_id(v, "identifier", 200)


class SnomedLookupInput(BaseValidatorModel):
    sctid: str
    include_abdm_live: bool | None = None
    include_snowstorm_live: bool | None = None

    @field_validator("sctid", mode="before")
    @classmethod
    def _check_sctid(cls, v: str) -> str:
        s = required_id(v, "sctid", 20)
        if not s.isdigit():
            raise ValueError("sctid must be a numeric SNOMED CT identifier")
        return s


class SnomedSearchInput(BaseValidatorModel):
    term: str
    active_only: bool = True
    limit: int = Field(default=10, ge=1, le=50)

    @field_validator("term", mode="before")
    @classmethod
    def _clean_term(cls, v: str) -> str:
        return required_id(v, "term", 200)


class CrosswalksQueueInput(BaseValidatorModel):
    verification_status: CrosswalkStatusLiteral | None = None
    entity_type: CrosswalkEntityLiteral | None = None
    source_code: str | None = None
    max_confidence: str | None = None
    limit: int = Field(default=25, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("source_code", mode="before")
    @classmethod
    def _clean_source(cls, v: str | None) -> str | None:
        return bounded_text(v, 50)

    @field_validator("max_confidence", mode="before")
    @classmethod
    def _clean_conf(cls, v: str | None) -> str | None:
        s = validate_numeric_str(v)
        if s is not None and not (0.0 <= float(s) <= 1.0):
            raise ValueError("max_confidence must be between 0 and 1")
        return s


class HospitalStockAlertsInput(BaseValidatorModel):
    statuses: list[str] = Field(default_factory=list)
    max_stock_qty: str | None = None
    limit: int = Field(default=25, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("statuses", mode="before")
    @classmethod
    def _clean_statuses(cls, v: Any) -> list[str]:
        valid = {"in_stock", "low_stock", "out_of_stock", "discontinued"}
        tokens = _parse_csv_tokens(v, lower=True, max_items=10)
        invalid = [t for t in tokens if t not in valid]
        if invalid:
            raise ValueError(f"Invalid availability statuses: {', '.join(invalid)}")
        return tokens

    @field_validator("max_stock_qty", mode="before")
    @classmethod
    def _clean_qty(cls, v: str | None) -> str | None:
        s = validate_numeric_str(v)
        if s is not None and float(s) < 0:
            raise ValueError("max_stock_qty must be >= 0")
        return s


class HospitalAliasesInput(BaseValidatorModel):
    q: str | None = None
    formulary_id: str | None = None
    limit: int = Field(default=25, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("q", mode="before")
    @classmethod
    def _clean_q(cls, v: str | None) -> str | None:
        return bounded_text(v, 200)

    @field_validator("formulary_id", mode="before")
    @classmethod
    def _clean_fid(cls, v: str | None) -> str | None:
        s = opt_str(v)
        return validate_uuid_str(s, "formulary_id") if s else None


class AuditEventsInput(BaseValidatorModel):
    event_category: AuditCategoryLiteral | None = None
    entity_type: str | None = None
    limit: int = Field(default=50, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("entity_type", mode="before")
    @classmethod
    def _clean_etype(cls, v: str | None) -> str | None:
        return bounded_text(v, 80)


class MedicineAuditLogInput(BaseValidatorModel):
    entity_table: str | None = None
    entity_uuid: str | None = None
    operation: AuditOpLiteral | None = None
    limit: int = Field(default=50, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("entity_table", mode="before")
    @classmethod
    def _clean_tbl(cls, v: str | None) -> str | None:
        return bounded_text(v, 80)

    @field_validator("entity_uuid", mode="before")
    @classmethod
    def _clean_uuid(cls, v: str | None) -> str | None:
        s = opt_str(v)
        return validate_uuid_str(s, "entity_uuid") if s else None


class CrosswalkHistoryInput(BaseValidatorModel):
    crosswalk_id: str | None = None
    limit: int = Field(default=50, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @field_validator("crosswalk_id", mode="before")
    @classmethod
    def _clean_cwid(cls, v: str | None) -> str | None:
        s = opt_str(v)
        return validate_uuid_str(s, "crosswalk_id") if s else None
