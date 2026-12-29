"""Hybrid ABDM Drug Registry / Terminology HTTP client with Redis token caching and fail-safe fallback."""

from __future__ import annotations

from dataclasses import dataclass
import logging
from typing import Any

import httpx

from pharma_core.cache import RedisCacheManager
from pharma_core.context import CoreConfig

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class AbdmLiveResult:
    items: list[dict[str, Any]]
    live_queried: bool
    status: str  # "ok" | "empty" | "disabled" | "unavailable"
    detail: str | None = None


def _normalize_abdm_record(raw: dict[str, Any]) -> dict[str, Any]:
    """Map varied ABDM drug/SNOMED API response entries into Gold v2 canonical read shapes."""
    sctid = (
        raw.get("abdm_generic_sctid")
        or raw.get("conceptId")
        or raw.get("sctid")
        or raw.get("id")
        or raw.get("code")
    )
    canonical = (
        raw.get("canonical_name")
        or raw.get("preferredTerm")
        or raw.get("term")
        or raw.get("genericName")
        or raw.get("name")
        or ""
    )
    brand_name = raw.get("brandName") or raw.get("brand_drug_name")
    dosage_form = raw.get("dosageForm") or raw.get("dosage_form") or raw.get("doseForm")
    salts = raw.get("saltComposition") or raw.get("salt_composition_display") or raw.get("composition")
    ingredients = raw.get("ingredients") if isinstance(raw.get("ingredients"), list) else []
    sctid_str = str(sctid) if sctid is not None else None

    return {
        "presentation_id": None,
        "presentation_name": raw.get("presentationName") or brand_name or canonical,
        "clinical_drug_id": None,
        "abdm_generic_sctid": sctid_str,
        "canonical_name": canonical,
        "salt_composition_display": salts,
        "dosage_form": dosage_form,
        "release_characteristic": raw.get("releaseCharacteristic") or raw.get("release_characteristic"),
        "branded_drug_id": None,
        "abdm_brand_sctid": str(raw["brandSctid"]) if raw.get("brandSctid") else None,
        "brand_drug_name": brand_name,
        "manufacturer_name": raw.get("manufacturer") or raw.get("manufacturer_name"),
        "pack_quantity": None,
        "pack_unit": None,
        "packaging_type": None,
        "prescription_required": raw.get("prescriptionRequired"),
        "offer_id": None,
        "legacy_medicine_id": None,
        "source_code": "abdm_live",
        "mrp": None,
        "price_per_unit": None,
        "price_currency": None,
        "availability_status": None,
        "fresh_until": None,
        "hospital_formulary_id": None,
        "hospital_mrp": None,
        "hospital_stock_qty": None,
        "hospital_availability_status": None,
        "ingredients": ingredients,
        "match_reason": "abdm_live_api",
        "match_score": float(raw.get("score") or 0.90),
        "live_fallback": True,
        "trust_summary": {
            "confidence_score": float(raw.get("score") or 0.90),
            "verification_status": "live_api_unverified",
            "match_method": "abdm_live_api",
            "sources_agreeing": ["abdm_live"],
            "snomed_active": raw.get("active", True),
            "freshness_status": "live_api",
        },
    }


class AbdmHybridClient:
    """Queries live ABDM Drug Registry / Gateway API when local Gold v2 lacks matches."""

    def __init__(
        self,
        config: CoreConfig,
        cache: RedisCacheManager,
        *,
        http_client: httpx.Client | None = None,
    ) -> None:
        self._cfg = config
        self._cache = cache
        self._http = http_client

    @property
    def enabled(self) -> bool:
        return bool(
            self._cfg.abdm_enabled
            and self._cfg.abdm_drug_search_url
            and (self._cfg.abdm_api_key or (self._cfg.abdm_client_id and self._cfg.abdm_client_secret))
        )

    def _get_client(self) -> tuple[httpx.Client, bool]:
        if self._http is not None:
            return self._http, False
        return httpx.Client(timeout=self._cfg.abdm_timeout_sec, follow_redirects=False), True

    def _get_bearer_token(self, client: httpx.Client) -> str | None:
        if not (self._cfg.abdm_auth_url and self._cfg.abdm_client_id and self._cfg.abdm_client_secret):
            return None
        cached_tok = self._cache.get_raw_value("abdm:oauth_access_token")
        if cached_tok:
            return cached_tok

        resp = client.post(
            self._cfg.abdm_auth_url,
            json={
                "clientId": self._cfg.abdm_client_id,
                "clientSecret": self._cfg.abdm_client_secret,
            },
            headers={"Content-Type": "application/json"},
        )
        resp.raise_for_status()
        body = resp.json()
        token = body.get("accessToken") or body.get("access_token")
        if not token:
            return None
        expires_in = int(body.get("expiresIn") or body.get("expires_in") or 900)
        ttl = max(30, expires_in - 60)
        self._cache.set_raw_value("abdm:oauth_access_token", str(token), ttl_sec=ttl)
        return str(token)

    def search_drugs(
        self,
        *,
        query: str | None = None,
        sctid: str | None = None,
        limit: int = 10,
    ) -> AbdmLiveResult:
        """Execute fail-safe hybrid lookup against ABDM endpoint; never raises on upstream outage."""
        if not self.enabled or not self._cfg.abdm_drug_search_url:
            return AbdmLiveResult(items=[], live_queried=False, status="disabled", detail="ABDM live API not configured.")

        term = (sctid or query or "").strip()
        if not term:
            return AbdmLiveResult(items=[], live_queried=False, status="empty")

        lock_key = f"abdm_search:{term.lower()}:{limit}"
        lock_token = self._cache.acquire_refresh_lock(lock_key, ttl_sec=10)
        client, should_close = self._get_client()
        try:
            headers: dict[str, str] = {"Accept": "application/json"}
            if self._cfg.abdm_api_key:
                headers["X-API-Key"] = self._cfg.abdm_api_key
            if self._cfg.abdm_cm_id:
                headers["X-CM-ID"] = self._cfg.abdm_cm_id
            bearer = self._get_bearer_token(client)
            if bearer:
                headers["Authorization"] = f"Bearer {bearer}"

            params: dict[str, Any] = {"limit": limit}
            if sctid:
                params["sctid"] = sctid
            if query:
                params["q"] = query

            resp = client.get(self._cfg.abdm_drug_search_url, params=params, headers=headers)
            resp.raise_for_status()
            payload = resp.json()
            raw_list: list[Any]
            if isinstance(payload, list):
                raw_list = payload
            elif isinstance(payload, dict):
                raw_list = (
                    payload.get("items")
                    or payload.get("results")
                    or payload.get("drugs")
                    or payload.get("concepts")
                    or []
                )
            else:
                raw_list = []

            normalized = [_normalize_abdm_record(r) for r in raw_list[:limit] if isinstance(r, dict)]
            return AbdmLiveResult(
                items=normalized,
                live_queried=True,
                status="ok" if normalized else "empty",
            )
        except Exception as exc:
            logger.warning("ABDM live API lookup failed (degraded safely): %s", exc)
            return AbdmLiveResult(
                items=[],
                live_queried=True,
                status="unavailable",
                detail="ABDM live registry temporarily unavailable.",
            )
        finally:
            self._cache.release_refresh_lock(lock_key, lock_token)
            if should_close:
                client.close()
