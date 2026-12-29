"""In-memory FakeRedis and FakeGoldV2Repository doubles for isolated deterministic tests."""

from __future__ import annotations

import copy
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import time
from typing import Any
import uuid

from redis.exceptions import ConnectionError as RedisConnectionError

TENANT_A = "11111111-1111-1111-1111-111111111111"
TENANT_B = "22222222-2222-2222-2222-222222222222"
USER_A = "alice@hospital-a.org"
USER_B = "bob@hospital-b.org"
SOURCE_1MG = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
SOURCE_ABDM = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
PRES_1 = "33333333-3333-3333-3333-333333333331"
PRES_2 = "33333333-3333-3333-3333-333333333332"
CD_1 = "44444444-4444-4444-4444-444444444441"
ING_1 = "55555555-5555-5555-5555-555555555551"
ING_2 = "55555555-5555-5555-5555-555555555552"


class FakeRedis:
    """Thread-safe minimal Redis double supporting TTL, MGET, INCR, SET NX, and Lua rate/lock scripts."""

    def __init__(self, *, fail_mode: bool = False) -> None:
        self.fail_mode = fail_mode
        self._store: dict[str, tuple[str, float | None]] = {}

    def _check(self) -> None:
        if self.fail_mode:
            raise RedisConnectionError("Simulated Redis outage")

    def _purge_if_expired(self, key: str) -> None:
        item = self._store.get(key)
        if item is not None and item[1] is not None and time.monotonic() >= item[1]:
            del self._store[key]

    def ping(self) -> bool:
        self._check()
        return True

    def get(self, key: str) -> str | None:
        self._check()
        self._purge_if_expired(key)
        item = self._store.get(key)
        return item[0] if item is not None else None

    def set(self, key: str, value: Any, *, nx: bool = False, ex: int | None = None) -> bool:
        self._check()
        self._purge_if_expired(key)
        if nx and key in self._store:
            return False
        exp = (time.monotonic() + ex) if ex is not None else None
        self._store[key] = (str(value), exp)
        return True

    def setex(self, key: str, ttl_sec: int, value: str) -> bool:
        return self.set(key, value, ex=ttl_sec)

    def mget(self, *keys: str) -> list[str | None]:
        self._check()
        return [self.get(k) for k in keys]

    def incr(self, key: str) -> int:
        self._check()
        self._purge_if_expired(key)
        cur = int(self._store[key][0]) if key in self._store else 0
        exp = self._store[key][1] if key in self._store else None
        nxt = cur + 1
        self._store[key] = (str(nxt), exp)
        return nxt

    def eval(self, script: str, numkeys: int, *args: Any) -> Any:
        self._check()
        key = str(args[0])
        if "PEXPIRE" in script:
            window_ms = int(args[1])
            self._purge_if_expired(key)
            now = time.monotonic()
            if key not in self._store:
                self._store[key] = ("1", now + (window_ms / 1000.0))
                return [1, window_ms]
            nxt = int(self._store[key][0]) + 1
            exp = self._store[key][1]
            if exp is None:
                exp = now + (window_ms / 1000.0)
            self._store[key] = (str(nxt), exp)
            pttl = max(1, int((exp - now) * 1000))
            return [nxt, pttl]

        if "redis.call('DEL'" in script:
            token = str(args[1])
            if self.get(key) == token:
                del self._store[key]
                return 1
            return 0

        raise NotImplementedError("Unsupported Lua script in FakeRedis")


class FakeGoldV2Repository:
    """Fake repository recording DB invocations to prove Redis caching and multi-tenant isolation."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, str]] = []  # (method, tenant_id, user_subject)
        now = datetime.now(timezone.utc)
        self.snapshots: dict[tuple[str, str], dict[str, Any]] = {
            (TENANT_A, USER_A): {
                "active": True,
                "tenant_id": TENANT_A,
                "tenant_code": "hospital_a",
                "user_subject": USER_A,
                "db_role": "hospital_reader",
                "member_classifications": ["clinical", "commercial"],
                "api_freshness_ttl_hours": 12,
                "entitled_sources": [
                    {
                        "source_id": SOURCE_ABDM,
                        "source_code": "abdm",
                        "visibility_scope": "global",
                        "allowed_classifications": ["clinical"],
                        "entitlement_expires_at": None,
                        "clinical_display_allowed": True,
                        "commercial_display_allowed": False,
                        "license_expires_at": None,
                    },
                    {
                        "source_id": SOURCE_1MG,
                        "source_code": "tata_1mg",
                        "visibility_scope": "global",
                        "allowed_classifications": ["clinical", "commercial"],
                        "entitlement_expires_at": None,
                        "clinical_display_allowed": True,
                        "commercial_display_allowed": True,
                        "license_expires_at": None,
                    },
                ],
                "expiry_timestamps": [],
            },
            (TENANT_B, USER_B): {
                "active": True,
                "tenant_id": TENANT_B,
                "tenant_code": "hospital_b",
                "user_subject": USER_B,
                "db_role": "hospital_reader",
                "member_classifications": ["clinical"],
                "api_freshness_ttl_hours": 24,
                "entitled_sources": [
                    {
                        "source_id": SOURCE_ABDM,
                        "source_code": "abdm",
                        "visibility_scope": "global",
                        "allowed_classifications": ["clinical"],
                        "entitlement_expires_at": None,
                        "clinical_display_allowed": True,
                        "commercial_display_allowed": False,
                        "license_expires_at": None,
                    }
                ],
                "expiry_timestamps": [],
            },
        }
        self.fresh_until_iso = (now + timedelta(minutes=10)).isoformat()
        self.db_ok = True

    def _record(self, method: str, tenant_id: str, user_subject: str) -> None:
        self.calls.append((method, tenant_id, user_subject))

    def check_readiness(self) -> dict[str, Any]:
        if not self.db_ok:
            raise OSError("DB connection refused")
        return {
            "status": "ok",
            "gold_schema": "gold",
            "base_table_count": 37,
            "views_found": ["api_medicines", "v_composition_candidates", "v_unified_medicines"],
            "missing_views": [],
        }

    def list_migrations(self) -> list[dict[str, Any]]:
        return [{"version": "0012_v2_grants_and_definer_ownership", "major_version": 2, "version_label": "v2"}]

    def get_auth_entitlement_snapshot(self, *, tenant_id: str, user_subject: str) -> dict[str, Any]:
        self._record("get_auth_entitlement_snapshot", tenant_id, user_subject)
        snap = self.snapshots.get((tenant_id, user_subject))
        if snap is None:
            return {"active": False, "tenant_id": tenant_id, "user_subject": user_subject}
        return copy.deepcopy(snap)

    def get_stats(self, *, tenant_id: str, user_subject: str) -> dict[str, Any]:
        self._record("get_stats", tenant_id, user_subject)
        return {
            "clinical_drugs": 100,
            "ingredients": 40,
            "branded_drugs": 120,
            "presentations": 150,
            "visible_offers": 10 if tenant_id == TENANT_A else 0,
            "hospital_formulary_items": 5 if tenant_id == TENANT_A else 9,
        }

    def _medicine_row(self, tenant_id: str, pid: str = PRES_1, name: str = "Dolo 650 Tablet") -> dict[str, Any]:
        is_a = tenant_id == TENANT_A
        return {
            "presentation_id": pid,
            "presentation_name": name,
            "clinical_drug_id": CD_1,
            "abdm_generic_sctid": "372665008123456789",
            "canonical_name": "Paracetamol 650 mg Tablet",
            "salt_composition_display": "Paracetamol (650mg)",
            "dosage_form": "Tablet",
            "release_characteristic": "Immediate Release",
            "branded_drug_id": str(uuid.UUID(int=10)),
            "abdm_brand_sctid": "998877665544332211",
            "crosswalk_confidence": Decimal("0.9500"),
            "crosswalk_verification_status": "auto_approved",
            "crosswalk_match_method": "built_in_sctid",
            "brand_drug_name": "Dolo 650",
            "manufacturer_name": "Micro Labs Ltd",
            "pack_quantity": Decimal("15"),
            "pack_unit": "tablets",
            "packaging_type": "strip",
            "prescription_required": False,
            "offer_id": str(uuid.UUID(int=20)) if is_a else None,
            "legacy_medicine_id": "1mg-dolo-650" if is_a else None,
            "source_code": "tata_1mg" if is_a else "abdm",
            "mrp": Decimal("33.60") if is_a else None,
            "price_per_unit": Decimal("2.24") if is_a else None,
            "price_currency": "INR" if is_a else None,
            "availability_status": "in_stock" if is_a else None,
            "fresh_until": self.fresh_until_iso if is_a else None,
            "hospital_formulary_id": str(uuid.UUID(int=30)) if is_a else str(uuid.UUID(int=31)),
            "hospital_mrp": Decimal("30.00") if is_a else Decimal("28.00"),
            "hospital_stock_qty": 400 if is_a else 120,
            "hospital_availability_status": "in_stock",
        }

    def search_medicines(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        q: str | None,
        dosage_form: str | None,
        availability_status: str | None,
        prescription_required: bool | None,
        sources: list[str] | tuple[str, ...] | None = None,
        fuzzy_threshold: float = 0.22,
        show_unverified_crosswalks: bool = False,
        limit: int = 25,
        offset: int = 0,
        decoded_cursor: tuple[str, str] | None = None,
    ) -> dict[str, Any]:
        self._record("search_medicines", tenant_id, user_subject)
        rows = [self._medicine_row(tenant_id, PRES_1, "Dolo 650 Tablet")]
        if q:
            rows = [r for r in rows if q.lower() in r["presentation_name"].lower()]
        return {
            "items": rows[:limit],
            "parsed_query": {"name_text": q.lower()} if q else None,
            "limit": limit,
            "offset": 0 if decoded_cursor else offset,
            "has_more": False,
            "next_cursor_parts": None,
        }

    def list_updated_medicines(self, *, tenant_id: str, user_subject: str, since: datetime, limit: int, offset: int) -> dict[str, Any]:
        self._record("list_updated_medicines", tenant_id, user_subject)
        return {"items": [self._medicine_row(tenant_id)], "limit": limit, "offset": offset, "has_more": False}

    def get_medicine_detail(self, *, tenant_id: str, user_subject: str, identifier: str) -> dict[str, Any] | None:
        self._record("get_medicine_detail", tenant_id, user_subject)
        if identifier in (PRES_1, "1mg-dolo-650"):
            return self._medicine_row(tenant_id)
        return None

    def batch_get_medicines(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        presentation_ids: list[str],
        legacy_medicine_ids: list[str],
    ) -> list[dict[str, Any]]:
        self._record("batch_get_medicines", tenant_id, user_subject)
        out = []
        if PRES_1 in presentation_ids or "1mg-dolo-650" in legacy_medicine_ids:
            out.append(self._medicine_row(tenant_id))
        return out

    def get_medicine_child_rows(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        child_kind: str,
        identifier: str,
        limit: int,
        offset: int,
        interaction_type: str | None = None,
    ) -> dict[str, Any]:
        self._record(f"child:{child_kind}", tenant_id, user_subject)
        sample = {
            "ingredients": [{"ingredient_id": ING_1, "ingredient_name": "Paracetamol", "strength_mg": Decimal("650")}],
            "uses": [{"use_text": "Fever relief", "source_code": "abdm"}],
            "warnings": [{"warning_text": "Avoid overdose", "source_code": "abdm"}],
            "side_effects": [{"side_effect_text": "Nausea", "source_code": "abdm"}],
            "drug_interactions": [{"interacting_drug_name": "Warfarin", "severity": "moderate"}],
            "food_interactions": [{"factor": "alcohol", "description": "Limit alcohol"}],
            "safety": [{"interaction_type": interaction_type or "pregnancy", "status": "CONSULT_DOCTOR"}],
            "images": [{"image_url": "https://cdn.example/dolo.jpg", "is_primary": True}],
        }
        return {
            "presentation_id": PRES_1,
            "clinical_drug_id": CD_1,
            "items": sample[child_kind],
            "limit": limit,
            "offset": offset,
            "has_more": False,
        }

    def get_clinical_drug_routes(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        clinical_drug_id: str,
    ) -> list[dict[str, Any]]:
        self._record("get_clinical_drug_routes", tenant_id, user_subject)
        return [{"route_id": str(uuid.uuid4()), "snomed_sctid": "26643006", "route_name": "Oral"}]

    def get_pack_variants(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        presentation_id: str,
        limit: int = 25,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        self._record("get_pack_variants", tenant_id, user_subject)
        return [
            {
                "presentation_id": str(uuid.UUID(int=99)),
                "presentation_name": "Dolo 650 (10 Tablets)",
                "pack_quantity": Decimal("10"),
                "pack_unit": "tablets",
                "packaging_type": "strip",
                "in_hospital_formulary": False,
            }
        ]

    def get_medicine_sources(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        identifier: str,
    ) -> dict[str, Any]:
        self._record("get_medicine_sources", tenant_id, user_subject)
        return {
            "presentation_id": PRES_1,
            "clinical_drug_id": CD_1,
            "redirected_from_merged_id": None,
            "offers": [
                {
                    "offer_id": str(uuid.UUID(int=20)),
                    "legacy_medicine_id": "1mg-dolo-650",
                    "source_code": "tata_1mg",
                    "mrp": Decimal("33.60"),
                    "price_per_unit": Decimal("2.24"),
                    "fresh_until": self.fresh_until_iso,
                    "verification_status": "verified",
                }
            ],
            "crosswalks": [
                {
                    "crosswalk_id": str(uuid.UUID(int=40)),
                    "source_code": "abdm",
                    "source_entity_type": "clinical_drug",
                    "external_code": "372665008123456789",
                    "confidence_score": Decimal("0.98"),
                    "verification_status": "approved",
                }
            ],
            "hospital_formulary_links": [
                {
                    "formulary_id": str(uuid.UUID(int=30)),
                    "local_drug_code": f"LOC-{tenant_id[:4]}",
                    "local_name": "Hospital Dolo 650",
                    "mapping_level": "presentation",
                }
            ],
        }

    def get_candidates_by_policy(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        identifier: str,
        policy: str,
        limit: int,
        offset: int,
    ) -> dict[str, Any]:
        self._record("get_candidates_by_policy", tenant_id, user_subject)
        return {
            "presentation_id": PRES_1,
            "clinical_drug_id": CD_1,
            "redirected_from_merged_id": None,
            "base_clinical_drug": {
                "clinical_drug_id": CD_1,
                "abdm_generic_sctid": "372665008123456789",
                "canonical_name": "Paracetamol 650 mg Tablet",
                "dosage_form": "Tablet",
                "has_brand": True,
                "routes": [{"snomed_sctid": "26643006", "route_name": "Oral"}],
            },
            "policy_applied": policy,
            "items": [self._medicine_row(tenant_id, PRES_2, "Calpol 650 Tablet")],
            "alternatives": [],
            "form_variants": [],
            "brand_family_siblings": [],
            "limit": limit,
            "offset": offset,
            "has_more": False,
        }

    def get_nomenclature_mapping(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        identifier: str,
        show_unverified_crosswalks: bool = False,
    ) -> dict[str, Any]:
        self._record("get_nomenclature_mapping", tenant_id, user_subject)
        return {
            "presentation_id": PRES_1,
            "clinical_drug": {
                "clinical_drug_id": CD_1,
                "abdm_generic_sctid": "372665008123456789",
                "canonical_name": "Paracetamol 650 mg Tablet",
                "dosage_form": "Tablet",
            },
            "crosswalks": [],
            "abdm_nomenclature_candidates": [],
        }

    def search_medicines_by_composition(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("search_medicines_by_composition", tenant_id, user_subject)
        return {
            "items": [self._medicine_row(tenant_id)],
            "limit": kwargs["limit"],
            "offset": kwargs["offset"],
            "has_more": False,
        }

    def fetch_regimen_clinical_data(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("fetch_regimen_clinical_data", tenant_id, user_subject)
        return {
            "resolved_drugs": [
                {"presentation_id": PRES_1, "clinical_drug_id": CD_1, "canonical_name": "Paracetamol 650 mg Tablet"}
            ],
            "drug_ingredients": [
                {
                    "clinical_drug_id": CD_1,
                    "ingredient_id": ING_1,
                    "ingredient_name": "Paracetamol",
                    "strength_raw": "650 mg",
                    "strength_mg": Decimal("650"),
                }
            ],
            "direct_ingredients": [],
            "ingredient_interactions": [],
            "safety_advice": [{"clinical_drug_id": CD_1, "interaction_type": "alcohol", "status": "UNSAFE", "description": "Avoid alcohol", "source_code": "abdm"}],
            "food_interactions": [],
            "drug_interactions": [],
        }

    def list_ingredients(self, *, tenant_id: str, user_subject: str, q: str | None, limit: int, offset: int) -> dict[str, Any]:
        self._record("list_ingredients", tenant_id, user_subject)
        return {
            "items": [{"ingredient_id": ING_1, "snomed_sctid": "387517004123456789", "ingredient_name": "Paracetamol"}],
            "limit": limit,
            "offset": offset,
            "has_more": False,
        }

    def search_medicines_by_ingredient(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("search_medicines_by_ingredient", tenant_id, user_subject)
        return {"items": [self._medicine_row(tenant_id)], "limit": kwargs["limit"], "offset": kwargs["offset"], "has_more": False}

    def get_ingredient_interactions(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("get_ingredient_interactions", tenant_id, user_subject)
        return {
            "items": [{"ingredient_a_id": ING_1, "ingredient_b_id": ING_2, "severity": "moderate", "source_code": "abdm"}],
            "limit": kwargs["limit"],
            "offset": kwargs["offset"],
            "has_more": False,
        }

    def search_drug_interactions(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("search_drug_interactions", tenant_id, user_subject)
        return {"items": [{"interacting_drug_name": "Warfarin", "severity": "moderate"}], "limit": kwargs["limit"], "offset": kwargs["offset"], "has_more": False}

    def search_safety_interactions(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("search_safety_interactions", tenant_id, user_subject)
        return {"items": [{"interaction_type": "alcohol", "status": "UNSAFE"}], "limit": kwargs["limit"], "offset": kwargs["offset"], "has_more": False}

    def list_parties(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("list_parties", tenant_id, user_subject)
        return {"items": [{"party_name": "Micro Labs Ltd", "presentation_count": 4}], "limit": kwargs["limit"], "offset": kwargs["offset"], "has_more": False}

    def medicines_by_party(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("medicines_by_party", tenant_id, user_subject)
        return {"items": [self._medicine_row(tenant_id)], "limit": kwargs["limit"], "offset": kwargs["offset"], "has_more": False}

    def list_hospital_formulary(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("list_hospital_formulary", tenant_id, user_subject)
        return {
            "items": [
                {
                    "formulary_id": str(uuid.UUID(int=30 if tenant_id == TENANT_A else 31)),
                    "tenant_id": tenant_id,
                    "local_drug_code": f"LOC-{tenant_id[:4]}",
                    "local_name": "Hospital Dolo 650",
                    "stock_qty": 400 if tenant_id == TENANT_A else 120,
                }
            ],
            "limit": kwargs["limit"],
            "offset": kwargs["offset"],
            "has_more": False,
        }

    def autocomplete_medicines(self, *, tenant_id: str, user_subject: str, q: str, **kwargs: Any) -> dict[str, Any]:
        self._record("autocomplete_medicines", tenant_id, user_subject)
        row = self._medicine_row(tenant_id)
        return {
            "query": q,
            "items": [
                {
                    "presentation_id": row["presentation_id"],
                    "clinical_drug_id": row["clinical_drug_id"],
                    "display_name": row["presentation_name"],
                    "canonical_name": row["canonical_name"],
                    "in_hospital_formulary": True,
                }
            ],
            "limit": kwargs["limit"],
            "has_more": False,
        }

    def get_medicine_substitutes(self, *, tenant_id: str, user_subject: str, identifier: str, **kwargs: Any) -> dict[str, Any]:
        self._record("get_medicine_substitutes", tenant_id, user_subject)
        if identifier == "missing":
            from pharma_core.errors import NotFoundError
            raise NotFoundError("not found")
        return {
            "index_medicine": {"presentation_id": PRES_1, "presentation_name": "Dolo 650 Tablet"},
            "policy_applied": kwargs.get("policy", "strict_clinical_drug"),
            "same_clinical_composition": [{**self._medicine_row(tenant_id, PRES_2, "Calpol 650 Tablet"), "unit_price_delta": "-0.2000", "unit_savings_pct": "8.93"}],
            "pack_variants": [],
            "strength_alternatives": [],
            "form_variants": [],
            "limit": kwargs["limit"],
            "offset": kwargs["offset"],
            "has_more": False,
        }

    def list_clinical_drugs(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("list_clinical_drugs", tenant_id, user_subject)
        return {
            "items": [{"clinical_drug_id": CD_1, "abdm_generic_sctid": "372665008123456789", "canonical_name": "Paracetamol 650 mg Tablet"}],
            "limit": kwargs["limit"],
            "offset": kwargs["offset"],
            "has_more": False,
        }

    def get_clinical_drug_detail(self, *, tenant_id: str, user_subject: str, identifier: str) -> dict[str, Any]:
        self._record("get_clinical_drug_detail", tenant_id, user_subject)
        return {
            "clinical_drug_id": CD_1,
            "abdm_generic_sctid": "372665008123456789",
            "canonical_name": "Paracetamol 650 mg Tablet",
            "ingredients": [{"ingredient_id": ING_1, "ingredient_name": "Paracetamol"}],
            "routes": [{"route_name": "Oral"}],
            "presentations": [self._medicine_row(tenant_id)],
        }

    def get_clinical_drug_presentations(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("get_clinical_drug_presentations", tenant_id, user_subject)
        return {
            "clinical_drug_id": CD_1,
            "items": [self._medicine_row(tenant_id)],
            "limit": kwargs["limit"],
            "offset": kwargs["offset"],
            "has_more": False,
        }

    def get_ingredient_detail(self, *, tenant_id: str, user_subject: str, identifier: str) -> dict[str, Any]:
        self._record("get_ingredient_detail", tenant_id, user_subject)
        return {"ingredient_id": ING_1, "ingredient_name": "Paracetamol", "cas_number": "103-90-2", "aliases": [], "safety_advice": []}

    def get_ingredient_safety_advice(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("get_ingredient_safety_advice", tenant_id, user_subject)
        return {"ingredient_id": ING_1, "items": [{"safety_type": "alcohol", "status": "CAUTION"}], "limit": kwargs["limit"], "offset": kwargs["offset"], "has_more": False}

    def list_dose_forms(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("list_dose_forms", tenant_id, user_subject)
        return {"items": [{"name": "Tablet", "snomed_sctid": "385055001"}], "limit": kwargs["limit"], "offset": kwargs["offset"], "has_more": False}

    def list_routes(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("list_routes", tenant_id, user_subject)
        return {"items": [{"name": "Oral", "snomed_sctid": "26643006"}], "limit": kwargs["limit"], "offset": kwargs["offset"], "has_more": False}

    def list_brand_families(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("list_brand_families", tenant_id, user_subject)
        return {"items": [{"family_name": "Dolo Family"}], "limit": kwargs["limit"], "offset": kwargs["offset"], "has_more": False}

    def get_brand_family_medicines(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("get_brand_family_medicines", tenant_id, user_subject)
        return {"brand_family": {"family_name": "Dolo Family"}, "items": [self._medicine_row(tenant_id)], "limit": kwargs["limit"], "offset": kwargs["offset"], "has_more": False}

    def lookup_snomed_concept(self, *, tenant_id: str, user_subject: str, sctid: str) -> dict[str, Any]:
        self._record("lookup_snomed_concept", tenant_id, user_subject)
        return {"sctid": sctid, "found": True, "matches": [{"entity_type": "ingredient", "entity_id": ING_1, "name": "Paracetamol"}]}

    def list_crosswalks(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("list_crosswalks", tenant_id, user_subject)
        return {"items": [{"verification_status": "pending_review"}], "limit": kwargs["limit"], "offset": kwargs["offset"], "has_more": False}

    def get_hospital_formulary_detail(self, *, tenant_id: str, user_subject: str, formulary_id: str) -> dict[str, Any]:
        self._record("get_hospital_formulary_detail", tenant_id, user_subject)
        return {"formulary_id": formulary_id, "local_drug_code": f"LOC-{tenant_id[:4]}", "aliases": [], "stocked_equivalents": []}

    def list_hospital_stock_alerts(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("list_hospital_stock_alerts", tenant_id, user_subject)
        return {"items": [{"local_drug_code": f"LOC-{tenant_id[:4]}", "availability_status": "low_stock"}], "limit": kwargs["limit"], "offset": kwargs["offset"], "has_more": False}

    def list_hospital_aliases(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("list_hospital_aliases", tenant_id, user_subject)
        return {"items": [{"alias_text": "Ward Dolo"}], "limit": kwargs["limit"], "offset": kwargs["offset"], "has_more": False}

    def list_sources(self, *, tenant_id: str, user_subject: str) -> list[dict[str, Any]]:
        self._record("list_sources", tenant_id, user_subject)
        return [{"source_code": "abdm", "tenant_allowed": True}]

    def get_hospital_settings(self, *, tenant_id: str, user_subject: str) -> dict[str, Any]:
        self._record("get_hospital_settings", tenant_id, user_subject)
        return {"tenant": {"tenant_id": tenant_id, "candidate_matching_policy": "strict_clinical_drug"}, "entitled_sources": []}

    def list_audit_events(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("list_audit_events", tenant_id, user_subject)
        return {"items": [{"event_category": "admin", "tenant_id": tenant_id}], "limit": kwargs["limit"], "offset": kwargs["offset"], "has_more": False}

    def list_medicine_audit_log(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("list_medicine_audit_log", tenant_id, user_subject)
        return {"items": [], "limit": kwargs["limit"], "offset": kwargs["offset"], "has_more": False}

    def list_crosswalk_history(self, *, tenant_id: str, user_subject: str, **kwargs: Any) -> dict[str, Any]:
        self._record("list_crosswalk_history", tenant_id, user_subject)
        return {"items": [], "limit": kwargs["limit"], "offset": kwargs["offset"], "has_more": False}
