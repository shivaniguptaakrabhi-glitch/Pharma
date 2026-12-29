"""Self-hosted Snowstorm SNOMED CT HTTP client with Redis caching and fail-safe fallback."""

from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
import logging
from typing import Any
from urllib.parse import quote

import httpx

from pharma_core.cache import RedisCacheManager
from pharma_core.context import CoreConfig

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class SnowstormResult:
    status: str  # "ok" | "not_found" | "disabled" | "unavailable"
    concept: dict[str, Any] | None = None
    items: list[dict[str, Any]] = field(default_factory=list)
    detail: str | None = None


def _normalize_snowstorm_concept(raw: dict[str, Any]) -> dict[str, Any]:
    fsn = raw.get("fsn")
    pt = raw.get("pt")
    fsn_term = fsn.get("term") if isinstance(fsn, dict) else (str(fsn) if fsn else None)
    pt_term = pt.get("term") if isinstance(pt, dict) else (str(pt) if pt else None)

    descriptions_out: list[dict[str, Any]] = []
    for d in raw.get("descriptions") or []:
        if not isinstance(d, dict):
            continue
        if not d.get("active", True):
            continue
        descriptions_out.append(
            {
                "description_id": str(d.get("descriptionId") or "") or None,
                "term": d.get("term"),
                "type": d.get("type"),
                "lang": d.get("lang"),
            }
        )

    return {
        "concept_id": str(raw.get("conceptId") or raw.get("id") or ""),
        "active": bool(raw.get("active", True)),
        "effective_time": raw.get("effectiveTime"),
        "module_id": str(raw.get("moduleId") or "") or None,
        "definition_status": raw.get("definitionStatus"),
        "fsn": fsn_term,
        "preferred_term": pt_term or fsn_term,
        "descriptions": descriptions_out[:25],
        "source": "snowstorm_self_hosted",
    }


class SnowstormClient:
    """Client for self-hosted Snowstorm SNOMED CT REST API (/browser/{branch}/concepts)."""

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
        return bool(self._cfg.snowstorm_enabled and self._cfg.snowstorm_base_url)

    def _headers(self) -> dict[str, str]:
        hdrs = {"Accept": "application/json", "Accept-Language": "en-US,en;q=0.9"}
        if self._cfg.snowstorm_bearer_token:
            hdrs["Authorization"] = f"Bearer {self._cfg.snowstorm_bearer_token}"
        if self._cfg.snowstorm_api_key:
            hdrs["X-API-Key"] = self._cfg.snowstorm_api_key
        return hdrs

    def _get_json(self, path: str, *, params: dict[str, Any] | None = None) -> tuple[int, Any]:
        base = (self._cfg.snowstorm_base_url or "").rstrip("/")
        url = f"{base}{path}"
        if self._http is not None:
            resp = self._http.get(url, params=params, headers=self._headers(), timeout=self._cfg.snowstorm_timeout_sec)
            return resp.status_code, (resp.json() if resp.content else {})

        with httpx.Client(
            timeout=self._cfg.snowstorm_timeout_sec,
            follow_redirects=False,
        ) as client:
            resp = client.get(url, params=params, headers=self._headers())
            return resp.status_code, (resp.json() if resp.content else {})

    def lookup_concept(self, sctid: str, *, branch: str | None = None) -> SnowstormResult:
        if not self.enabled:
            return SnowstormResult(status="disabled", items=[])

        use_branch = quote((branch or self._cfg.snowstorm_branch or "MAIN").strip(), safe="/")
        clean_id = sctid.strip()
        cache_key = f"snowstorm:concept:{use_branch}:{clean_id}"
        cached = self._cache.get_raw_value(cache_key)
        if cached:
            try:
                return SnowstormResult(status="ok", concept=json.loads(cached), items=[])
            except ValueError:
                pass

        try:
            code, data = self._get_json(f"/browser/{use_branch}/concepts/{quote(clean_id, safe='')}")
            if code == 404:
                return SnowstormResult(status="not_found", items=[])
            if code >= 400 or not isinstance(data, dict):
                return SnowstormResult(status="unavailable", items=[], detail=f"Snowstorm HTTP {code}")
            norm = _normalize_snowstorm_concept(data)
            self._cache.set_raw_value(cache_key, json.dumps(norm), ttl_sec=self._cfg.snowstorm_cache_ttl_sec)
            return SnowstormResult(status="ok", concept=norm, items=[norm])
        except (httpx.HTTPError, ValueError) as exc:
            logger.warning("Snowstorm lookup_concept failed: %s", exc)
            return SnowstormResult(status="unavailable", items=[], detail=str(exc))

    def search_concepts(
        self,
        term: str,
        *,
        active_only: bool = True,
        limit: int = 10,
        branch: str | None = None,
    ) -> SnowstormResult:
        if not self.enabled:
            return SnowstormResult(status="disabled", items=[])

        use_branch = quote((branch or self._cfg.snowstorm_branch or "MAIN").strip(), safe="/")
        clean_term = term.strip()
        bounded_limit = max(1, min(int(limit), 50))
        qhash = hashlib.sha256(f"{use_branch}|{active_only}|{bounded_limit}|{clean_term}".encode("utf-8")).hexdigest()[:24]
        cache_key = f"snowstorm:search:{qhash}"
        cached = self._cache.get_raw_value(cache_key)
        if cached:
            try:
                items = json.loads(cached)
                if isinstance(items, list):
                    return SnowstormResult(status="ok", items=items)
            except ValueError:
                pass

        try:
            code, data = self._get_json(
                f"/browser/{use_branch}/concepts",
                params={"term": clean_term, "activeFilter": str(bool(active_only)).lower(), "limit": bounded_limit},
            )
            if code >= 400 or not isinstance(data, dict):
                return SnowstormResult(status="unavailable", items=[], detail=f"Snowstorm HTTP {code}")
            raw_items = data.get("items") or []
            norm_items = [_normalize_snowstorm_concept(it) for it in raw_items if isinstance(it, dict)][:bounded_limit]
            self._cache.set_raw_value(cache_key, json.dumps(norm_items), ttl_sec=self._cfg.snowstorm_cache_ttl_sec)
            return SnowstormResult(status="ok", items=norm_items)
        except (httpx.HTTPError, ValueError) as exc:
            logger.warning("Snowstorm search_concepts failed: %s", exc)
            return SnowstormResult(status="unavailable", items=[], detail=str(exc))
