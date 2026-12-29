"""Unit tests for Pydantic v2 REST input validators."""

from __future__ import annotations

import pytest
from pydantic import ValidationError as PydanticValidationError

from app.validators.clinical_ops import (
    BatchSubstitutesInput,
    HospitalStockAlertsInput,
    PrescriptionCheckInput,
    SnomedLookupInput,
)
from app.validators.discovery import (
    CacheInvalidateInput,
    IngredientMedicinesInput,
    ListPartiesInput,
)
from app.validators.medicine import (
    BatchGetMedicinesInput,
    SearchMedicinesInput,
    UpdatedSinceInput,
)
from tests.fakes import PRES_1, TENANT_A


def test_search_medicines_validator_trims_and_bounds() -> None:
    model = SearchMedicinesInput(q="  Dolo 650  ", limit=50, offset=10)
    assert model.q == "Dolo 650"
    assert model.limit == 50
    assert model.offset == 10

    with pytest.raises(PydanticValidationError):
        SearchMedicinesInput(limit=101)

    with pytest.raises(PydanticValidationError):
        SearchMedicinesInput(q="x" * 201)


def test_updated_since_validator() -> None:
    ok = UpdatedSinceInput(since="2026-12-20T00:00:00Z")
    assert ok.since == "2026-12-20T00:00:00Z"

    with pytest.raises(PydanticValidationError):
        UpdatedSinceInput(since="not-a-timestamp")


def test_batch_validator_enforces_uuids_and_max_100() -> None:
    ok = BatchGetMedicinesInput(presentation_ids=[PRES_1], legacy_medicine_ids=["1mg-10"])
    assert ok.presentation_ids == [PRES_1]

    with pytest.raises(PydanticValidationError):
        BatchGetMedicinesInput()

    with pytest.raises(PydanticValidationError):
        BatchGetMedicinesInput(presentation_ids=["bad-uuid"])

    with pytest.raises(PydanticValidationError):
        BatchGetMedicinesInput(legacy_medicine_ids=[f"id-{i}" for i in range(101)])


def test_ingredient_medicines_strength_bounds() -> None:
    ok = IngredientMedicinesInput(
        ingredient_identifier="paracetamol",
        min_strength="400",
        max_strength="650",
        unit="mg",
    )
    assert ok.min_strength == "400"

    with pytest.raises(PydanticValidationError):
        IngredientMedicinesInput(ingredient_identifier="paracetamol", min_strength="700", max_strength="500")

    with pytest.raises(PydanticValidationError):
        IngredientMedicinesInput(ingredient_identifier="paracetamol", strength="nan")


def test_cache_invalidate_and_party_validators() -> None:
    ok_cat = CacheInvalidateInput(scope="catalog")
    assert ok_cat.target_id is None

    ok_ten = CacheInvalidateInput(scope="tenant", target_id=TENANT_A)
    assert ok_ten.target_id == TENANT_A

    with pytest.raises(PydanticValidationError):
        CacheInvalidateInput(scope="tenant")

    with pytest.raises(PydanticValidationError):
        ListPartiesInput(role="wholesaler")  # type: ignore[arg-type]


def test_prescription_snomed_and_ops_validators() -> None:
    ok_rx = PrescriptionCheckInput(proposed_presentation_ids=[PRES_1], allergy_ingredients=["ibuprofen"])
    assert ok_rx.proposed_presentation_ids == [PRES_1]

    with pytest.raises(PydanticValidationError):
        PrescriptionCheckInput()

    with pytest.raises(PydanticValidationError):
        SnomedLookupInput(sctid="not-numeric")

    with pytest.raises(PydanticValidationError):
        HospitalStockAlertsInput(statuses=["invalid_status"])

    ok_sub = BatchSubstitutesInput(identifiers=[PRES_1, "1mg-10"], only_in_stock=True)
    assert len(ok_sub.identifiers) == 2
