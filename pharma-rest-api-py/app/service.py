"""Thin REST service facade delegating all business logic to pharma_core.MedicineIntelligenceEngine."""

from __future__ import annotations

from typing import Any

from app.config import AppConfig, load_config
from pharma_core.abdm_client import AbdmHybridClient
from pharma_core.abdm_persistence import AbdmLivePersister
from pharma_core.cache import RedisCacheManager
from pharma_core.context import RequestContext
from pharma_core.engine import MedicineIntelligenceEngine
from pharma_core.repository import ChildKind, GoldV2Repository
from app.validators.clinical_ops import (
    AuditEventsInput,
    AutocompleteInput,
    BatchSubstitutesInput,
    ClinicalDrugPresentationsInput,
    CrosswalkHistoryInput,
    CrosswalksQueueInput,
    HospitalAliasesInput,
    HospitalStockAlertsInput,
    IdentifierLookupInput,
    ListClinicalDrugsInput,
    MedicineAuditLogInput,
    PrescriptionCheckInput,
    SnomedLookupInput,
    SnomedSearchInput,
    SubstitutesInput,
)
from app.validators.discovery import (
    CacheInvalidateInput,
    CompositionCandidatesInput,
    HospitalFormularyInput,
    IngredientInteractionsInput,
    IngredientMedicinesInput,
    ListPartiesInput,
    ListSearchInput,
    PartyMedicinesInput,
    RegimenCheckInput,
    RelationshipListInput,
    SearchDrugInteractionsInput,
    SearchSafetyInteractionsInput,
)
from app.validators.medicine import (
    BatchGetMedicinesInput,
    CompositionSearchInput,
    MedicineChildInput,
    MedicineIdentifierInput,
    MedicineSafetyInput,
    NomenclatureLookupInput,
    SearchMedicinesInput,
    UpdatedSinceInput,
)


def _ctx(tenant_id: str, user_subject: str) -> RequestContext:
    return RequestContext(tenant_id=tenant_id, user_subject=user_subject)


class PharmaRestService:
    """Thin adapter forwarding validated REST payloads into standalone MedicineIntelligenceEngine."""

    def __init__(
        self,
        repo: GoldV2Repository,
        cache: RedisCacheManager,
        *,
        config: AppConfig | None = None,
        abdm_client: AbdmHybridClient | None = None,
        abdm_persister: AbdmLivePersister | None = None,
        engine: MedicineIntelligenceEngine | None = None,
    ) -> None:
        cfg = config or load_config()
        self.engine = engine or MedicineIntelligenceEngine(
            repo,
            cache,
            config=cfg,
            abdm_client=abdm_client,
            abdm_persister=abdm_persister,
        )

    def readiness(self) -> dict[str, Any]:
        return self.engine.readiness()

    def list_migrations(self, *, tenant_id: str, user_subject: str) -> list[dict[str, Any]]:
        return self.engine.list_migrations(_ctx(tenant_id, user_subject))

    def get_stats(self, *, tenant_id: str, user_subject: str) -> tuple[dict[str, Any], str]:
        return self.engine.get_stats(_ctx(tenant_id, user_subject))

    def search_medicines(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: SearchMedicinesInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.search_medicines(
            _ctx(tenant_id, user_subject),
            q=req.q,
            dosage_form=req.dosage_form,
            availability_status=req.availability_status,
            prescription_required=req.prescription_required,
            sources=req.sources,
            include_abdm_live=req.include_abdm_live,
            limit=req.limit,
            offset=req.offset,
            cursor=req.cursor,
        )

    def search_medicines_by_composition(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: CompositionSearchInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.search_medicines_by_composition(
            _ctx(tenant_id, user_subject),
            ingredients=[item.model_dump() for item in req.ingredients],
            exact_match=req.exact_match,
            dosage_form=req.dosage_form,
            sources=req.sources,
            limit=req.limit,
            offset=req.offset,
        )

    def list_updated_medicines(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: UpdatedSinceInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.list_updated_medicines(
            _ctx(tenant_id, user_subject),
            since=req.since,
            limit=req.limit,
            offset=req.offset,
        )

    def get_medicine_detail(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: MedicineIdentifierInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.get_medicine_profile(
            _ctx(tenant_id, user_subject),
            identifier=req.identifier,
            include_abdm_live=req.include_abdm_live,
        )

    def batch_get_medicines(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: BatchGetMedicinesInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.batch_get_medicines(
            _ctx(tenant_id, user_subject),
            presentation_ids=req.presentation_ids,
            legacy_medicine_ids=req.legacy_medicine_ids,
        )

    def get_medicine_children(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        child_kind: ChildKind,
        req: MedicineChildInput | MedicineSafetyInput,
    ) -> tuple[dict[str, Any], str]:
        interaction_type = req.interaction_type if isinstance(req, MedicineSafetyInput) else None
        return self.engine.get_medicine_children(
            _ctx(tenant_id, user_subject),
            child_kind=child_kind,
            identifier=req.identifier,
            limit=req.limit,
            offset=req.offset,
            interaction_type=interaction_type,
        )

    def get_composition_candidates(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: CompositionCandidatesInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.find_candidates(
            _ctx(tenant_id, user_subject),
            identifier=req.identifier,
            policy=req.policy,
            limit=req.limit,
            offset=req.offset,
        )

    def get_medicine_sources(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: MedicineIdentifierInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.get_medicine_sources(
            _ctx(tenant_id, user_subject),
            identifier=req.identifier,
        )

    def get_medicine_relationships(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: RelationshipListInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.get_medicine_relationships(
            _ctx(tenant_id, user_subject),
            identifier=req.identifier,
            relationship_types=req.relationship_types,
            limit=req.limit,
            offset=req.offset,
        )

    def get_nomenclature_mapping(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: NomenclatureLookupInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.map_nomenclature(
            _ctx(tenant_id, user_subject),
            identifier=req.identifier,
            include_abdm_live=req.include_abdm_live,
        )

    def check_regimen_safety(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: RegimenCheckInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.check_regimen_safety(
            _ctx(tenant_id, user_subject),
            presentation_ids=req.presentation_ids,
            clinical_drug_ids=req.clinical_drug_ids,
            ingredient_ids=req.ingredient_ids,
            patient_flags=req.patient_flags,
        )

    def list_ingredients(self, *, tenant_id: str, user_subject: str, req: ListSearchInput) -> tuple[dict[str, Any], str]:
        return self.engine.list_ingredients(_ctx(tenant_id, user_subject), q=req.q, limit=req.limit, offset=req.offset)

    def search_medicines_by_ingredient(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: IngredientMedicinesInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.search_medicines_by_ingredient(
            _ctx(tenant_id, user_subject),
            ingredient_identifier=req.ingredient_identifier,
            strength=req.strength,
            min_strength=req.min_strength,
            max_strength=req.max_strength,
            lt_strength=req.lt_strength,
            gt_strength=req.gt_strength,
            unit=req.unit,
            sources=req.sources,
            limit=req.limit,
            offset=req.offset,
        )

    def get_ingredient_interactions(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: IngredientInteractionsInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.get_ingredient_interactions(
            _ctx(tenant_id, user_subject),
            ingredient_a=req.ingredient_a,
            ingredient_b=req.ingredient_b,
            limit=req.limit,
            offset=req.offset,
        )

    def search_drug_interactions(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: SearchDrugInteractionsInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.search_drug_interactions(
            _ctx(tenant_id, user_subject),
            drug=req.drug,
            severity=req.severity,
            limit=req.limit,
            offset=req.offset,
        )

    def search_safety_interactions(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: SearchSafetyInteractionsInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.search_safety_interactions(
            _ctx(tenant_id, user_subject),
            interaction_type=req.interaction_type,
            status=req.status,
            limit=req.limit,
            offset=req.offset,
        )

    def list_parties(self, *, tenant_id: str, user_subject: str, req: ListPartiesInput) -> tuple[dict[str, Any], str]:
        return self.engine.list_parties(
            _ctx(tenant_id, user_subject), role=req.role, q=req.q, limit=req.limit, offset=req.offset
        )

    def medicines_by_party(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: PartyMedicinesInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.medicines_by_party(
            _ctx(tenant_id, user_subject),
            party_name=req.party_name,
            role=req.role,
            sources=req.sources,
            limit=req.limit,
            offset=req.offset,
        )

    def list_hospital_formulary(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: HospitalFormularyInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.list_hospital_formulary(
            _ctx(tenant_id, user_subject),
            q=req.q,
            availability_status=req.availability_status,
            limit=req.limit,
            offset=req.offset,
        )

    def invalidate_cache(self, *, tenant_id: str, user_subject: str, req: CacheInvalidateInput) -> dict[str, Any]:
        return self.engine.invalidate_cache(_ctx(tenant_id, user_subject), scope=req.scope, target_id=req.target_id)

    def get_metrics(self, *, tenant_id: str, user_subject: str) -> dict[str, Any]:
        return self.engine.get_metrics(_ctx(tenant_id, user_subject))

    def autocomplete_medicines(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: AutocompleteInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.autocomplete_medicines(
            _ctx(tenant_id, user_subject), q=req.q, sources=req.sources, limit=req.limit
        )

    def get_medicine_substitutes(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: SubstitutesInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.get_medicine_substitutes(
            _ctx(tenant_id, user_subject),
            identifier=req.identifier,
            policy=req.policy,
            only_in_stock=req.only_in_stock,
            limit=req.limit,
            offset=req.offset,
        )

    def batch_medicine_substitutes(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: BatchSubstitutesInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.batch_medicine_substitutes(
            _ctx(tenant_id, user_subject),
            identifiers=req.identifiers,
            policy=req.policy,
            only_in_stock=req.only_in_stock,
            limit_per_medicine=req.limit_per_medicine,
        )

    def list_clinical_drugs(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: ListClinicalDrugsInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.list_clinical_drugs(
            _ctx(tenant_id, user_subject),
            q=req.q,
            dosage_form=req.dosage_form,
            route=req.route,
            release_characteristic=req.release_characteristic,
            ingredient_count=req.ingredient_count,
            limit=req.limit,
            offset=req.offset,
        )

    def get_clinical_drug_profile(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: IdentifierLookupInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.get_clinical_drug_profile(_ctx(tenant_id, user_subject), identifier=req.identifier)

    def get_clinical_drug_presentations(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: ClinicalDrugPresentationsInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.get_clinical_drug_presentations(
            _ctx(tenant_id, user_subject),
            identifier=req.identifier,
            sources=req.sources,
            limit=req.limit,
            offset=req.offset,
        )

    def check_prescription(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: PrescriptionCheckInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.check_prescription(
            _ctx(tenant_id, user_subject),
            current_presentation_ids=req.current_presentation_ids,
            current_clinical_drug_ids=req.current_clinical_drug_ids,
            current_ingredient_ids=req.current_ingredient_ids,
            proposed_presentation_ids=req.proposed_presentation_ids,
            proposed_clinical_drug_ids=req.proposed_clinical_drug_ids,
            proposed_ingredient_ids=req.proposed_ingredient_ids,
            patient_flags=req.patient_flags,
            allergy_ingredients=req.allergy_ingredients,
            include_ingredient_safety=req.include_ingredient_safety,
        )

    def get_ingredient_profile(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: IdentifierLookupInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.get_ingredient_profile(_ctx(tenant_id, user_subject), identifier=req.identifier)

    def get_ingredient_safety_advice(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: IdentifierLookupInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.get_ingredient_safety_advice(
            _ctx(tenant_id, user_subject), identifier=req.identifier, limit=req.limit, offset=req.offset
        )

    def list_dose_forms(self, *, tenant_id: str, user_subject: str, req: ListSearchInput) -> tuple[dict[str, Any], str]:
        return self.engine.list_dose_forms(_ctx(tenant_id, user_subject), q=req.q, limit=req.limit, offset=req.offset)

    def list_routes(self, *, tenant_id: str, user_subject: str, req: ListSearchInput) -> tuple[dict[str, Any], str]:
        return self.engine.list_routes(_ctx(tenant_id, user_subject), q=req.q, limit=req.limit, offset=req.offset)

    def list_brand_families(self, *, tenant_id: str, user_subject: str, req: ListSearchInput) -> tuple[dict[str, Any], str]:
        return self.engine.list_brand_families(_ctx(tenant_id, user_subject), q=req.q, limit=req.limit, offset=req.offset)

    def get_brand_family_medicines(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: IdentifierLookupInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.get_brand_family_medicines(
            _ctx(tenant_id, user_subject), identifier=req.identifier, limit=req.limit, offset=req.offset
        )

    def lookup_snomed_concept(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: SnomedLookupInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.lookup_snomed_concept(
            _ctx(tenant_id, user_subject),
            sctid=req.sctid,
            include_abdm_live=req.include_abdm_live,
            include_snowstorm_live=req.include_snowstorm_live,
        )

    def search_snomed_concepts(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: SnomedSearchInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.search_snomed_concepts(
            _ctx(tenant_id, user_subject),
            term=req.term,
            active_only=req.active_only,
            limit=req.limit,
        )

    def list_crosswalks(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: CrosswalksQueueInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.list_crosswalks(
            _ctx(tenant_id, user_subject),
            verification_status=req.verification_status,
            entity_type=req.entity_type,
            source_code=req.source_code,
            max_confidence=req.max_confidence,
            limit=req.limit,
            offset=req.offset,
        )

    def get_hospital_formulary_detail(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: IdentifierLookupInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.get_hospital_formulary_detail(_ctx(tenant_id, user_subject), formulary_id=req.identifier)

    def list_hospital_stock_alerts(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: HospitalStockAlertsInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.list_hospital_stock_alerts(
            _ctx(tenant_id, user_subject),
            statuses=req.statuses,
            max_stock_qty=req.max_stock_qty,
            limit=req.limit,
            offset=req.offset,
        )

    def list_hospital_aliases(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: HospitalAliasesInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.list_hospital_aliases(
            _ctx(tenant_id, user_subject),
            q=req.q,
            formulary_id=req.formulary_id,
            limit=req.limit,
            offset=req.offset,
        )

    def list_sources(self, *, tenant_id: str, user_subject: str) -> tuple[dict[str, Any], str]:
        return self.engine.list_sources(_ctx(tenant_id, user_subject))

    def get_hospital_settings(self, *, tenant_id: str, user_subject: str) -> tuple[dict[str, Any], str]:
        return self.engine.get_hospital_settings(_ctx(tenant_id, user_subject))

    def list_audit_events(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: AuditEventsInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.list_audit_events(
            _ctx(tenant_id, user_subject),
            event_category=req.event_category,
            entity_type=req.entity_type,
            limit=req.limit,
            offset=req.offset,
        )

    def list_medicine_audit_log(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: MedicineAuditLogInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.list_medicine_audit_log(
            _ctx(tenant_id, user_subject),
            entity_table=req.entity_table,
            entity_uuid=req.entity_uuid,
            operation=req.operation,
            limit=req.limit,
            offset=req.offset,
        )

    def list_crosswalk_history(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        req: CrosswalkHistoryInput,
    ) -> tuple[dict[str, Any], str]:
        return self.engine.list_crosswalk_history(
            _ctx(tenant_id, user_subject), crosswalk_id=req.crosswalk_id, limit=req.limit, offset=req.offset
        )
