"""Ranked Exact/Alias/Fuzzy Search, Selective Source Scope Filtering, and Hybrid ABDM Fallback."""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Sequence

from pharma_core.abdm_client import AbdmHybridClient
from pharma_core.normalization import parse_search_query
from pharma_core.repository import GoldV2Repository
from pharma_core.trust_freshness import annotate_collection


def _should_query_abdm_live(
    *,
    sources: Sequence[str] | None,
    include_abdm_live: bool | None,
    abdm_enabled: bool,
    q: str | None,
    local_count: int,
    offset: int,
) -> bool:
    if include_abdm_live is False or not q or len(q.strip()) < 2 or offset > 0 or local_count > 0:
        return False
    cleaned_sources = [str(s).strip().lower() for s in (sources or []) if s]
    if "hospital" in cleaned_sources and "abdm" not in cleaned_sources and "abdm_live" not in cleaned_sources:
        return False
    if "tata_1mg" in cleaned_sources and "abdm" not in cleaned_sources and "abdm_live" not in cleaned_sources:
        return False
    if include_abdm_live is True:
        return True
    if "abdm" in cleaned_sources or "abdm_live" in cleaned_sources:
        return True
    return len(cleaned_sources) == 0 and abdm_enabled


class SearchIntelligenceEngine:
    """Orchestrates query parsing, selective multi-source DB search, and fail-safe live ABDM fallback."""

    def __init__(
        self,
        repo: GoldV2Repository,
        abdm_client: AbdmHybridClient,
        *,
        fuzzy_threshold: float = 0.22,
    ) -> None:
        self._repo = repo
        self._abdm = abdm_client
        self._fuzzy_threshold = fuzzy_threshold

    def search_medicines(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        snapshot: dict[str, Any],
        q: str | None,
        dosage_form: str | None,
        availability_status: str | None,
        prescription_required: bool | None,
        sources: Sequence[str] | None,
        include_abdm_live: bool | None,
        limit: int,
        offset: int,
        decoded_cursor: tuple[str, str] | None,
    ) -> dict[str, Any]:
        cleaned_sources = [str(s).strip().lower() for s in (sources or []) if s]
        abdm_only_live = cleaned_sources == ["abdm_live"]

        if abdm_only_live:
            local_res: dict[str, Any] = {
                "items": [],
                "parsed_query": None,
                "limit": limit,
                "offset": offset,
                "has_more": False,
                "next_cursor_parts": None,
            }
        else:
            local_res = self._repo.search_medicines(
                tenant_id=tenant_id,
                user_subject=user_subject,
                q=q,
                dosage_form=dosage_form,
                availability_status=availability_status,
                prescription_required=prescription_required,
                sources=sources,
                fuzzy_threshold=self._fuzzy_threshold,
                show_unverified_crosswalks=bool(snapshot.get("show_unverified_crosswalks", False)),
                limit=limit,
                offset=offset,
                decoded_cursor=decoded_cursor,
            )

        local_items = local_res.get("items") or []
        abdm_meta: dict[str, Any] = {"live_queried": False, "status": "not_needed"}

        if (abdm_only_live and include_abdm_live is not False) or _should_query_abdm_live(
            sources=sources,
            include_abdm_live=include_abdm_live,
            abdm_enabled=self._abdm.enabled,
            q=q,
            local_count=len(local_items),
            offset=offset,
        ):
            parsed = parse_search_query(q)
            sctid = parsed.clean_text if parsed.is_numeric_sctid else None
            live = self._abdm.search_drugs(query=None if sctid else (parsed.name_text or q), sctid=sctid, limit=limit)
            abdm_meta = {
                "live_queried": live.live_queried,
                "status": live.status,
                "detail": live.detail,
            }
            if live.items:
                local_res["items"] = live.items
                local_res["has_more"] = False

        annotated = annotate_collection(local_res)
        annotated["sources_filter"] = cleaned_sources or ["all"]
        annotated["abdm_hybrid"] = abdm_meta
        return annotated

    def search_by_ingredient(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        ingredient_identifier: str,
        strength: Decimal | None,
        min_strength: Decimal | None,
        max_strength: Decimal | None,
        lt_strength: Decimal | None,
        gt_strength: Decimal | None,
        unit: str | None,
        sources: Sequence[str] | None,
        limit: int,
        offset: int,
    ) -> dict[str, Any]:
        res = self._repo.search_medicines_by_ingredient(
            tenant_id=tenant_id,
            user_subject=user_subject,
            ingredient_identifier=ingredient_identifier,
            strength=strength,
            min_strength=min_strength,
            max_strength=max_strength,
            lt_strength=lt_strength,
            gt_strength=gt_strength,
            unit=unit,
            sources=sources,
            limit=limit,
            offset=offset,
        )
        return annotate_collection(res)

    def search_by_composition(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        ingredients: Sequence[dict[str, Any]],
        exact_match: bool,
        dosage_form: str | None,
        sources: Sequence[str] | None,
        limit: int,
        offset: int,
    ) -> dict[str, Any]:
        res = self._repo.search_medicines_by_composition(
            tenant_id=tenant_id,
            user_subject=user_subject,
            ingredients=ingredients,
            exact_match=exact_match,
            dosage_form=dosage_form,
            sources=sources,
            limit=limit,
            offset=offset,
        )
        return annotate_collection(res)
