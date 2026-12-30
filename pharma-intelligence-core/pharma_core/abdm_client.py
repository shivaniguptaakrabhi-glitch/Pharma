"""Hybrid ABDM Drug Registry v1 / Gateway v3 HTTP client with Redis token caching and fail-safe fallback."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import logging
from typing import Any
import uuid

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


def _abdm_utc_timestamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _normalize_abdm_record(raw: dict[str, Any]) -> dict[str, Any]:
    """Map ABDM Drug Registry v1 (search, brand, generics) entries into Gold v2 canonical read shapes."""
    generic_obj = raw.get("generic") if isinstance(raw.get("generic"), dict) else {}
    brand_obj = raw.get("brand") if isinstance(raw.get("brand"), dict) else {}
    supplier_obj = raw.get("supplier") if isinstance(raw.get("supplier"), dict) else {}

    sctid = (
        raw.get("genericIdentifier")
        or generic_obj.get("identifier")
        or raw.get("abdm_generic_sctid")
        or raw.get("conceptId")
        or raw.get("sctid")
        or raw.get("id")
        or raw.get("code")
    )
    brand_sctid = (
        raw.get("brandIdentifier")
        or brand_obj.get("identifier")
        or raw.get("brandSctid")
    )
    canonical = (
        raw.get("genericName")
        or generic_obj.get("name")
        or raw.get("canonical_name")
        or raw.get("preferredTerm")
        or raw.get("term")
        or raw.get("name")
        or ""
    )
    brand_name = raw.get("brandName") or brand_obj.get("name") or raw.get("brand_drug_name")
    dosage_form = raw.get("doseForm") or raw.get("dosageForm") or raw.get("dosage_form")
    manufacturer = raw.get("supplierName") or supplier_obj.get("name") or raw.get("manufacturer") or raw.get("manufacturer_name")
    supplier_sctid = raw.get("supplierIdentifier") or supplier_obj.get("identifier")
    license_status = raw.get("licenseStatus") or brand_obj.get("licenseStatus")

    routes: list[str] = []
    if isinstance(raw.get("routeOfAdministrations"), list):
        for r in raw["routeOfAdministrations"]:
            if isinstance(r, dict) and r.get("name"):
                routes.append(str(r["name"]).strip())
            elif isinstance(r, str) and r.strip():
                routes.append(r.strip())

    alternate_drugs: list[dict[str, str]] = []
    if isinstance(raw.get("alternateDrugs"), list):
        for alt in raw["alternateDrugs"][:20]:
            if isinstance(alt, dict) and (alt.get("brandIdentifier") or alt.get("brandName")):
                alternate_drugs.append(
                    {
                        "abdm_brand_sctid": str(alt.get("brandIdentifier") or ""),
                        "brand_drug_name": str(alt.get("brandName") or ""),
                    }
                )

    ingredients: list[dict[str, Any]] = []
    if isinstance(raw.get("substances"), list):
        for idx, sub in enumerate(raw["substances"], 1):
            if isinstance(sub, dict):
                ingredients.append({
                    "ingredient_order": idx,
                    "snomed_sctid": str(sub.get("identifier") or "") or None,
                    "ingredient_name": sub.get("name"),
                })
    elif isinstance(raw.get("substanceIdentifier"), list) or isinstance(raw.get("substanceName"), list):
        s_ids = raw.get("substanceIdentifier") or []
        s_names = raw.get("substanceName") or []
        for idx in range(max(len(s_ids), len(s_names))):
            ingredients.append({
                "ingredient_order": idx + 1,
                "snomed_sctid": str(s_ids[idx]) if idx < len(s_ids) and s_ids[idx] is not None else None,
                "ingredient_name": s_names[idx] if idx < len(s_names) else None,
            })
    elif isinstance(raw.get("ingredients"), list):
        ingredients = raw["ingredients"]

    salts = (
        raw.get("saltComposition")
        or raw.get("salt_composition_display")
        or raw.get("composition")
        or (" + ".join(str(i["ingredient_name"]) for i in ingredients if i.get("ingredient_name")) or None)
    )
    sctid_str = str(sctid) if sctid is not None else None
    brand_sctid_str = str(brand_sctid) if brand_sctid is not None else None
    ing_sctids = sorted({str(i["snomed_sctid"]) for i in ingredients if i.get("snomed_sctid")})

    source_ids: dict[str, Any] = {}
    if sctid_str:
        source_ids["abdm_generic_sctid"] = sctid_str
    if brand_sctid_str:
        source_ids["abdm_brand_sctid"] = brand_sctid_str
    if ing_sctids:
        source_ids["snomed_ingredient_sctids"] = ing_sctids

    return {
        "presentation_id": None,
        "presentation_name": raw.get("presentationName") or brand_name or canonical,
        "clinical_drug_id": None,
        "abdm_generic_sctid": sctid_str,
        "canonical_name": canonical,
        "salt_composition_display": salts,
        "dosage_form": dosage_form,
        "routes": routes,
        "release_characteristic": raw.get("releaseCharacteristic") or raw.get("release_characteristic"),
        "branded_drug_id": None,
        "abdm_brand_sctid": brand_sctid_str,
        "brand_drug_name": brand_name,
        "abdm_supplier_sctid": str(supplier_sctid) if supplier_sctid is not None else None,
        "manufacturer_name": manufacturer,
        "license_status": str(license_status) if license_status is not None else None,
        "indication": generic_obj.get("indication") or raw.get("indication"),
        "contraindication": generic_obj.get("contraIndication") or raw.get("contraIndication"),
        "alternate_drugs": alternate_drugs,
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
        "source_ids": source_ids,
        "match_reason": "abdm_live_api",
        "match_score": float(raw["score"]) if raw.get("score") is not None else None,
        "live_fallback": True,
        "trust_summary": {
            "confidence_score": float(raw["score"]) if raw.get("score") is not None else None,
            "verification_status": "live_api_unverified",
            "match_method": "abdm_live_api",
            "sources_agreeing": ["abdm_live"],
            "snomed_active": raw.get("active"),
            "freshness_status": "live_api",
        },
    }


class AbdmHybridClient:
    """Queries live ABDM Drug Registry v1 / Gateway v3 API when local Gold v2 lacks matches."""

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
            and (
                self._cfg.abdm_api_key
                or (self._cfg.abdm_auth_url and self._cfg.abdm_client_id and self._cfg.abdm_client_secret)
            )
        )

    def _get_client(self) -> tuple[httpx.Client, bool]:
        if self._http is not None:
            return self._http, False
        return httpx.Client(timeout=self._cfg.abdm_timeout_sec, follow_redirects=False), True

    def _registry_base_url(self) -> str:
        url = (self._cfg.abdm_drug_search_url or "").rstrip("/")
        if url.endswith("/search"):
            return url[: -len("/search")]
        return url

    def _get_bearer_token(self, client: httpx.Client, *, force_refresh: bool = False) -> str | None:
        if not (self._cfg.abdm_auth_url and self._cfg.abdm_client_id and self._cfg.abdm_client_secret):
            return None
        if not force_refresh:
            cached_tok = self._cache.get_raw_value("abdm:oauth_access_token")
            if cached_tok:
                return cached_tok

        resp = client.post(
            self._cfg.abdm_auth_url,
            json={
                "clientId": self._cfg.abdm_client_id,
                "clientSecret": self._cfg.abdm_client_secret,
                "grantType": "client_credentials",
            },
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json",
                "REQUEST-ID": str(uuid.uuid4()),
                "TIMESTAMP": _abdm_utc_timestamp(),
                "X-CM-ID": self._cfg.abdm_cm_id or "sbx",
            },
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

    def _auth_headers(self, client: httpx.Client, *, force_refresh: bool = False) -> dict[str, str]:
        headers: dict[str, str] = {"Accept": "application/json"}
        if self._cfg.abdm_api_key:
            headers["X-API-Key"] = self._cfg.abdm_api_key
        if self._cfg.abdm_cm_id:
            headers["X-CM-ID"] = self._cfg.abdm_cm_id
        bearer = self._get_bearer_token(client, force_refresh=force_refresh)
        if bearer:
            headers["Authorization"] = f"Bearer {bearer}"
        return headers

    def _get_with_auth_retry(
        self,
        client: httpx.Client,
        url: str,
        *,
        params: dict[str, Any] | None = None,
    ) -> httpx.Response:
        headers = self._auth_headers(client)
        resp = client.get(url, params=params, headers=headers)
        if (
            resp.status_code == 401
            and self._cfg.abdm_auth_url
            and self._cfg.abdm_client_id
            and self._cfg.abdm_client_secret
        ):
            headers = self._auth_headers(client, force_refresh=True)
            resp = client.get(url, params=params, headers=headers)
        return resp

    @staticmethod
    def _merge_search_detail(search_item: dict[str, Any], detail_body: dict[str, Any]) -> dict[str, Any]:
        merged = dict(search_item)
        for key in (
            "generic",
            "brand",
            "supplier",
            "substances",
            "routeOfAdministrations",
            "doseForm",
            "alternateDrugs",
        ):
            if detail_body.get(key) is not None and merged.get(key) is None:
                merged[key] = detail_body[key]
        return merged

    def _fetch_detail_for_item(self, client: httpx.Client, base: str, item: dict[str, Any]) -> dict[str, Any]:
        if item.get("doseForm") and (item.get("generic") or item.get("indication")):
            return item
        bid = str(item.get("brandIdentifier") or "").strip()
        gid = str(item.get("genericIdentifier") or "").strip()
        candidate_paths: list[str] = []
        if bid.isdigit():
            candidate_paths.append(f"{base}/brand/{bid}")
        if gid.isdigit():
            candidate_paths.append(f"{base}/generics/{gid}")
        for path in candidate_paths:
            try:
                r_det = self._get_with_auth_retry(client, path)
                if r_det.status_code == 200:
                    det_body = r_det.json()
                    if isinstance(det_body, dict) and (det_body.get("generic") or det_body.get("brand")):
                        return self._merge_search_detail(item, det_body)
            except Exception:
                continue
        return item

    def get_substance(self, substance_sctid: str) -> dict[str, Any] | None:
        """Fetch substance details via ABDM Drug Registry v1 GET /substances/{substanceIdentifier}."""
        sid = (substance_sctid or "").strip()
        if not self.enabled or not sid.isdigit():
            return None
        base = self._registry_base_url()
        client, should_close = self._get_client()
        try:
            resp = self._get_with_auth_retry(client, f"{base}/substances/{sid}")
            if resp.status_code != 200:
                return None
            body = resp.json()
            return body if isinstance(body, dict) else None
        except Exception as exc:
            logger.warning("ABDM substance lookup failed: %s", exc)
            return None
        finally:
            if should_close:
                client.close()

    def get_supplier(self, supplier_sctid: str, *, page: int = 0, limit: int = 10) -> dict[str, Any] | None:
        """Fetch supplier details and catalog slice via ABDM GET /suppliers/{supplierIdentifier}."""
        sid = (supplier_sctid or "").strip()
        if not self.enabled or not sid.isdigit():
            return None
        base = self._registry_base_url()
        client, should_close = self._get_client()
        try:
            resp = self._get_with_auth_retry(
                client,
                f"{base}/suppliers/{sid}",
                params={"page": max(0, int(page)), "limit": max(1, int(limit))},
            )
            if resp.status_code != 200:
                return None
            body = resp.json()
            return body if isinstance(body, dict) else None
        except Exception as exc:
            logger.warning("ABDM supplier lookup failed: %s", exc)
            return None
        finally:
            if should_close:
                client.close()

    def search_drugs(
        self,
        *,
        query: str | None = None,
        sctid: str | None = None,
        limit: int = 10,
        page: int = 0,
        enrich: bool = True,
    ) -> AbdmLiveResult:
        """Execute fail-safe lookup against ABDM Drug Registry v1 (/search, /generics/{id}, /brand/{id})."""
        if not self.enabled or not self._cfg.abdm_drug_search_url:
            return AbdmLiveResult(items=[], live_queried=False, status="disabled", detail="ABDM live API not configured.")

        term = (sctid or query or "").strip()
        if not term:
            return AbdmLiveResult(items=[], live_queried=False, status="empty")

        client, should_close = self._get_client()
        try:
            base = self._registry_base_url()
            raw_list: list[Any] = []

            if sctid and sctid.strip().isdigit():
                sid = sctid.strip()
                for path in (f"{base}/generics/{sid}", f"{base}/brand/{sid}"):
                    r_det = self._get_with_auth_retry(client, path)
                    if r_det.status_code == 200:
                        det_body = r_det.json()
                        if isinstance(det_body, dict) and (det_body.get("generic") or det_body.get("brand")):
                            raw_list = [det_body]
                            break
                    elif r_det.status_code >= 500:
                        r_det.raise_for_status()

            if not raw_list:
                params: dict[str, Any] = {"q": query or sctid, "page": max(0, int(page)), "limit": max(1, int(limit))}
                resp = self._get_with_auth_retry(client, self._cfg.abdm_drug_search_url, params=params)
                resp.raise_for_status()
                payload = resp.json()
                if isinstance(payload, list):
                    raw_list = payload
                elif isinstance(payload, dict):
                    raw_list = (
                        payload.get("drugDetails")
                        or payload.get("items")
                        or payload.get("results")
                        or payload.get("drugs")
                        or payload.get("concepts")
                        or []
                    )

            capped = [r for r in raw_list[:limit] if isinstance(r, dict)]
            if enrich and capped:
                enriched_raw: list[dict[str, Any]] = []
                for idx, item in enumerate(capped):
                    if idx < 5:
                        enriched_raw.append(self._fetch_detail_for_item(client, base, item))
                    else:
                        enriched_raw.append(item)
                capped = enriched_raw

            normalized = [_normalize_abdm_record(r) for r in capped]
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
            if should_close:
                client.close()
