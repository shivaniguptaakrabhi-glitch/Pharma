"""Ranked Exact/Alias/Fuzzy Search, Selective Source Scope Filtering, and Hybrid ABDM Fallback."""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Sequence

from pharma_core.abdm_client import AbdmHybridClient
from pharma_core.abdm_persistence import AbdmLivePersister
from pharma_core.cache import RedisCacheManager
from pharma_core.normalization import DOSAGE_FORM_ALIASES, parse_search_query
from pharma_core.repository import GoldV2Repository
from pharma_core.trust_freshness import annotate_collection


def _norm_form_token(val: str | None) -> str:
    tokens = [t.strip(".,()/").lower() for t in str(val or "").split() if t.strip()]
    for tok in reversed(tokens):
        if tok in DOSAGE_FORM_ALIASES:
            return DOSAGE_FORM_ALIASES[tok]
    return str(val or "").strip().lower()


def _filter_live_abdm_items(
    items: list[dict[str, Any]],
    *,
    dosage_form: str | None,
    availability_status: str | None,
    prescription_required: bool | None,
    parsed_strengths_mg: Sequence[Decimal] | None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], str | None]:
    """Enforce original search filters against live ABDM items; never present unverified mismatches as confirmed hits."""
    if not items:
        return [], [], None

    if availability_status:
        return [], list(items), "availability_unverified_in_abdm_live"

    req_form = _norm_form_token(dosage_form) if dosage_form else None
    matched: list[dict[str, Any]] = []
    unverified: list[dict[str, Any]] = []

    for item in items:
        if req_form:
            item_form_raw = str(item.get("dosage_form") or "").strip()
            item_form_norm = _norm_form_token(item_form_raw) if item_form_raw else ""
            item_name_norm = _norm_form_token(item.get("canonical_name") or item.get("presentation_name"))
            if item_form_norm != req_form and item_name_norm != req_form and req_form not in item_form_raw.lower():
                unverified.append(item)
                continue

        if prescription_required is not None:
            if item.get("prescription_required") is not prescription_required:
                unverified.append(item)
                continue

        if parsed_strengths_mg:
            item_q = parse_search_query(str(item.get("canonical_name") or item.get("presentation_name") or ""))
            if item_q.strengths_mg:
                ok_strengths = all(
                    any(
                        abs(float(ist) - float(req_st)) <= max(0.01, float(req_st) * 0.01)
                        for ist in item_q.strengths_mg
                    )
                    for req_st in parsed_strengths_mg
                )
                if not ok_strengths:
                    unverified.append(item)
                    continue

        matched.append(item)

    mismatch_reason = None
    if not matched and unverified:
        mismatch_reason = "filters_not_satisfied_by_abdm_live"
    return matched, unverified, mismatch_reason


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
        abdm_persister: AbdmLivePersister | None = None,
        cache: RedisCacheManager | None = None,
    ) -> None:
        self._repo = repo
        self._abdm = abdm_client
        self._fuzzy_threshold = fuzzy_threshold
        self._abdm_persister = abdm_persister
        self._cache = cache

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
            page_num = offset // max(1, limit)
            live = self._abdm.search_drugs(
                query=None if sctid else (parsed.name_text or q),
                sctid=sctid,
                limit=limit,
                page=page_num,
            )
            items_out = live.items
            persisted_count = 0
            if items_out and self._abdm_persister is not None and self._abdm_persister.enabled:
                items_out, persisted_count = self._abdm_persister.persist_items(items_out)
                if persisted_count > 0 and self._cache is not None:
                    self._cache.bump_catalog_epoch()
            abdm_meta: dict[str, Any] = {
                "live_queried": live.live_queried,
                "status": live.status,
                "detail": live.detail,
                "persisted_count": persisted_count,
            }
            filtered_items, unverified_items, filter_reason = _filter_live_abdm_items(
                items_out,
                dosage_form=dosage_form,
                availability_status=availability_status,
                prescription_required=prescription_required,
                parsed_strengths_mg=parsed.strengths_mg,
            )
            if unverified_items:
                abdm_meta["unverified_candidates"] = unverified_items
            if filter_reason:
                abdm_meta["filter_mismatch_reason"] = filter_reason
            if filtered_items:
                local_res["items"] = filtered_items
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
