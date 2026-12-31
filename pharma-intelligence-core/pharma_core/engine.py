"""Unified MedicineIntelligenceEngine facade orchestrating all 5 core modules with tenant RLS & Redis caching."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal, InvalidOperation
import logging
import time
from typing import Any, Callable, Sequence

from pharma_core.abdm_client import AbdmHybridClient
from pharma_core.abdm_persistence import AbdmLivePersister
from pharma_core.audit import emit_core_audit_event
from pharma_core.cache import RedisCacheManager, compute_entitlement_fingerprint, compute_safe_ttl
from pharma_core.clinical_rules import ClinicalRulesEngine
from pharma_core.context import CoreConfig, RequestContext
from pharma_core.errors import NotFoundError, PermissionDeniedError, ValidationError
from pharma_core.metrics import CoreMetricsCollector
from pharma_core.normalization import decode_cursor, encode_cursor, to_json_safe
from pharma_core.relationship_engine import ALL_RELATIONSHIP_TYPES, RelationshipIntelligenceEngine
from pharma_core.repository import ChildKind, GoldV2Repository
from pharma_core.search_engine import SearchIntelligenceEngine
from pharma_core.snowstorm_client import SnowstormClient
from pharma_core.trust_freshness import annotate_collection, annotate_trust_metadata

logger = logging.getLogger(__name__)
_NOT_FOUND_SENTINEL = "__not_found__"


def _parse_optional_decimal(raw: str | None) -> Decimal | None:
    if raw is None:
        return None
    try:
        return Decimal(raw)
    except InvalidOperation as exc:
        raise ValidationError("Invalid numeric strength value.") from exc


def _extract_freshness_timestamps(payload: Any) -> list[str | None]:
    timestamps: list[str | None] = []
    rows: list[Any] = []
    if isinstance(payload, dict):
        if isinstance(payload.get("items"), list):
            rows = payload["items"]
        else:
            rows = [payload]
    elif isinstance(payload, list):
        rows = payload

    for row in rows:
        if isinstance(row, dict) and row.get("fresh_until"):
            timestamps.append(str(row["fresh_until"]))
    return timestamps


class MedicineIntelligenceEngine:
    """Adapter-agnostic Intelligence Core used cleanly by REST API and MCP Server adapters."""

    def __init__(
        self,
        repo: GoldV2Repository,
        cache: RedisCacheManager,
        *,
        config: CoreConfig,
        abdm_client: AbdmHybridClient | None = None,
        abdm_persister: AbdmLivePersister | None = None,
        snowstorm_client: SnowstormClient | None = None,
    ) -> None:
        self.repo = repo
        self.cache = cache
        self.config = config
        self.abdm = abdm_client or AbdmHybridClient(config, cache)
        self.abdm_persister = abdm_persister
        self.snowstorm = snowstorm_client or SnowstormClient(config, cache)
        self.search_engine = SearchIntelligenceEngine(
            repo,
            self.abdm,
            fuzzy_threshold=config.fuzzy_similarity_threshold,
            abdm_persister=self.abdm_persister,
            cache=cache,
        )
        self.relationship_engine = RelationshipIntelligenceEngine(
            repo,
            self.abdm,
            abdm_persister=self.abdm_persister,
            cache=cache,
        )
        self.clinical_rules = ClinicalRulesEngine(repo)
        self.metrics = CoreMetricsCollector()

    def readiness(self) -> dict[str, Any]:
        db_status = self.repo.check_readiness()
        if not self.cache.enabled:
            redis_state: dict[str, Any] = {"status": "disabled", "detail": None}
        else:
            ok, err = self.cache.ping()
            redis_state = {"status": "ok" if ok else "degraded", "detail": err}
        return {
            **db_status,
            "redis": redis_state,
            "abdm_hybrid_enabled": self.abdm.enabled,
            "abdm_writeback_enabled": bool(self.abdm_persister and self.abdm_persister.enabled),
        }

    def _enrich_payload_provenance(self, ctx: RequestContext, payload: dict[str, Any]) -> dict[str, Any]:
        """Attach rolled-up 1mg, ABDM, SNOMED CT, and hospital source_ids across clinical_drug_id equivalents."""
        if not isinstance(payload, dict):
            return payload
        fetch_fn = getattr(self.repo, "fetch_rolled_up_provenance", None)
        if not callable(fetch_fn):
            return payload

        pids: list[str] = []
        cids: list[str] = []

        def _scan(node: Any) -> None:
            if isinstance(node, dict):
                pid = node.get("presentation_id")
                cid = node.get("clinical_drug_id")
                if pid:
                    pids.append(str(pid))
                if cid:
                    cids.append(str(cid))
                for val in node.values():
                    _scan(val)
            elif isinstance(node, list):
                for item in node:
                    _scan(item)

        _scan(payload)
        if not pids and not cids:
            return payload

        try:
            rollup = fetch_fn(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                presentation_ids=pids,
                clinical_drug_ids=cids,
            )
        except Exception as exc:
            logger.debug("Rolled-up provenance lookup skipped: %s", exc)
            return payload

        if not isinstance(rollup, dict):
            return payload
        by_cd = rollup.get("by_clinical_drug") or {}
        pres_to_cd = rollup.get("pres_to_cd") or {}
        if not by_cd:
            return payload

        agg_scalars: dict[str, str] = {}
        agg_lists: dict[str, set[str]] = {
            "tata_1mg_ids": set(),
            "abdm_brand_sctids": set(),
            "snomed_ingredient_sctids": set(),
            "snomed_route_sctids": set(),
            "hospital_local_drug_codes": set(),
        }

        def _apply(node: Any) -> Any:
            if isinstance(node, dict):
                pid = str(node.get("presentation_id") or "")
                cid = str(node.get("clinical_drug_id") or "") or pres_to_cd.get(pid, "")
                updated = {k: _apply(v) for k, v in node.items()}
                extra = by_cd.get(cid) if cid else None
                if isinstance(extra, dict) and extra:
                    existing = dict(updated.get("source_ids") or {}) if isinstance(updated.get("source_ids"), dict) else {}
                    # Presentation items keep only their own product/brand provenance (tata_1mg_id, own abdm_brand_sctid,
                    # own hospital_local_drug_code) and inherit only shared generic/SNOMED terminology identifiers.
                    allowed_keys = (
                        {"abdm_generic_sctid", "snomed_dose_form_sctid", "snomed_ingredient_sctids", "snomed_route_sctids"}
                        if pid
                        else {k for k in extra.keys() if k != "abdm_brand_sctid"}
                    )
                    for k, v in extra.items():
                        if k not in allowed_keys:
                            continue
                        if isinstance(v, list):
                            cur_list = list(existing.get(k) or []) if isinstance(existing.get(k), list) else []
                            merged_list = sorted({str(x) for x in [*cur_list, *v] if x})[:10]
                            if merged_list:
                                existing[k] = merged_list
                        elif v is not None:
                            existing.setdefault(k, v)
                    for sk in ("abdm_generic_sctid", "abdm_brand_sctid", "tata_1mg_id", "snomed_dose_form_sctid", "hospital_local_drug_code"):
                        sv = existing.get(sk)
                        if sv:
                            agg_scalars.setdefault(sk, str(sv))
                            list_key = {
                                "abdm_brand_sctid": "abdm_brand_sctids",
                                "tata_1mg_id": "tata_1mg_ids",
                                "hospital_local_drug_code": "hospital_local_drug_codes",
                            }.get(sk)
                            if list_key:
                                agg_lists[list_key].add(str(sv))
                    for lk in ("abdm_brand_sctids", "tata_1mg_ids", "snomed_ingredient_sctids", "snomed_route_sctids", "hospital_local_drug_codes"):
                        lv = existing.get(lk)
                        if isinstance(lv, list):
                            agg_lists[lk].update(str(x) for x in lv if x)
                    updated["source_ids"] = existing
                return updated
            if isinstance(node, list):
                return [_apply(item) for item in node]
            return node

        enriched = _apply(payload)
        if isinstance(enriched, dict) and "source_ids" not in enriched:
            summary: dict[str, Any] = dict(agg_scalars)
            for k, vals in agg_lists.items():
                if vals:
                    summary[k] = sorted(vals)[:10]
            if summary:
                enriched["source_ids"] = summary
        return enriched

    def _resolve_session_snapshot(self, ctx: RequestContext) -> tuple[dict[str, Any], str, tuple[int, int] | None]:
        snapshot = self.cache.get_auth_snapshot(ctx.tenant_id, ctx.user_subject)
        if snapshot is not None:
            expiries = snapshot.get("expiry_timestamps") or []
            if not snapshot.get("active") or (expiries and compute_safe_ttl(1, iso_expiries=expiries) == 0):
                snapshot = None

        if snapshot is None:
            raw_snapshot = self.repo.get_auth_entitlement_snapshot(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
            )
            snapshot = to_json_safe(raw_snapshot)
            if not snapshot.get("active"):
                self.metrics.record_auth_denial()
                raise PermissionDeniedError(
                    "Access denied: inactive tenant, inactive membership, or no tenant membership."
                )
            self.cache.set_auth_snapshot(ctx.tenant_id, ctx.user_subject, snapshot)

        if not snapshot.get("active"):
            self.metrics.record_auth_denial()
            raise PermissionDeniedError("Access denied: tenant membership is inactive.")

        ent_fp = compute_entitlement_fingerprint(snapshot)
        epochs = self.cache.get_epochs(ctx.tenant_id)
        return snapshot, ent_fp, epochs

    def _collect_expiries(self, snapshot: dict[str, Any], payload: Any) -> list[str | None]:
        expiries: list[str | None] = list(snapshot.get("expiry_timestamps") or [])
        expiries.extend(_extract_freshness_timestamps(payload))
        return expiries

    def _run_cached(
        self,
        *,
        ctx: RequestContext,
        endpoint: str,
        params: dict[str, Any],
        loader: Callable[[dict[str, Any]], Any],
        max_ttl_sec: int | None = None,
        negative_cache: bool = False,
        not_found_message: str = "Requested resource was not found.",
    ) -> tuple[Any, str]:
        started_ns = time.monotonic_ns()
        final_status = "BYPASS"
        outcome = "error"
        result_payload: Any = None
        try:
            snapshot, ent_fp, epochs = self._resolve_session_snapshot(ctx)
            tenant_ttl_hours = snapshot.get("api_freshness_ttl_hours")

            if not self.cache.enabled:
                data = to_json_safe(loader(snapshot))
                if data is None and negative_cache:
                    raise NotFoundError(not_found_message)
                final_status = "BYPASS"
                outcome = "ok"
                result_payload = data
                return data, "BYPASS"

            degraded = epochs is None
            cache_key: str | None = None
            if not degraded and epochs is not None:
                cat_ep, ten_ep = epochs
                cache_key = self.cache.build_scoped_key(
                    tenant_id=ctx.tenant_id,
                    ent_fingerprint=ent_fp,
                    catalog_epoch=cat_ep,
                    tenant_epoch=ten_ep,
                    endpoint=endpoint,
                    params=params,
                )
                cached = self.cache.get_cached_json(cache_key)
                if cached.status == "HIT":
                    if isinstance(cached.value, dict) and cached.value.get(_NOT_FOUND_SENTINEL):
                        final_status = "HIT"
                        raise NotFoundError(not_found_message)
                    hit_expiries = self._collect_expiries(snapshot, cached.value)
                    if not hit_expiries or compute_safe_ttl(1, iso_expiries=hit_expiries) > 0:
                        final_status = "HIT"
                        outcome = "ok"
                        result_payload = cached.value
                        return cached.value, "HIT"
                elif cached.status == "DEGRADED":
                    degraded = True

            safe_data = to_json_safe(loader(snapshot))
            transient_abdm_unavailable = bool(
                isinstance(safe_data, dict)
                and safe_data.pop("_abdm_transient_unavailable", False)
            )
            if transient_abdm_unavailable and safe_data == {}:
                safe_data = None
            if safe_data is None and negative_cache:
                if not degraded and not transient_abdm_unavailable and cache_key is not None:
                    neg_ttl = compute_safe_ttl(
                        min(self.cache.negative_ttl_sec, max_ttl_sec or self.cache.negative_ttl_sec),
                        tenant_ttl_hours=tenant_ttl_hours,
                        iso_expiries=snapshot.get("expiry_timestamps"),
                    )
                    if neg_ttl > 0:
                        self.cache.set_cached_json(cache_key, {_NOT_FOUND_SENTINEL: True}, ttl_sec=neg_ttl)
                final_status = "DEGRADED" if degraded else "MISS"
                raise NotFoundError(not_found_message)

            if not degraded and cache_key is not None:
                ttl = compute_safe_ttl(
                    max_ttl_sec or self.cache.default_ttl_sec,
                    tenant_ttl_hours=tenant_ttl_hours,
                    iso_expiries=self._collect_expiries(snapshot, safe_data),
                )
                abdm_status = None
                if isinstance(safe_data, dict):
                    abdm_status = (
                        (safe_data.get("abdm_hybrid") or {}).get("status")
                        or safe_data.get("abdm_live_status")
                        or ("ok" if safe_data.get("live_fallback") else None)
                    )
                if abdm_status == "unavailable" or transient_abdm_unavailable:
                    ttl = 0
                elif abdm_status == "ok":
                    ttl = min(ttl, self.config.abdm_live_cache_ttl_sec)
                if ttl > 0 and not self.cache.set_cached_json(cache_key, safe_data, ttl_sec=ttl):
                    degraded = True

            final_status = "DEGRADED" if degraded else "MISS"
            outcome = "ok"
            result_payload = safe_data
            return safe_data, final_status
        finally:
            duration_ms = (time.monotonic_ns() - started_ns) / 1_000_000.0
            zero_results = (
                endpoint == "medicines:search"
                and outcome == "ok"
                and isinstance(result_payload, dict)
                and not (result_payload.get("items") or [])
            )
            abdm_live_called = isinstance(result_payload, dict) and (
                (result_payload.get("abdm_hybrid") or {}).get("status") == "ok"
                or result_payload.get("abdm_live_status") == "ok"
                or bool(result_payload.get("live_fallback"))
            )
            self.metrics.record_operation(
                operation=endpoint,
                cache_status=final_status,
                duration_ms=duration_ms,
                outcome=outcome,
                zero_results=zero_results,
                abdm_live_called=abdm_live_called,
            )
            emit_core_audit_event(
                ctx,
                operation=endpoint,
                cache_status=final_status,
                duration_ms=duration_ms,
                outcome=outcome,
            )

    def list_migrations(self, ctx: RequestContext) -> list[dict[str, Any]]:
        started_ns = time.monotonic_ns()
        outcome = "error"
        try:
            self._resolve_session_snapshot(ctx)
            rows = to_json_safe(self.repo.list_migrations())
            outcome = "ok"
            return rows
        finally:
            duration_ms = (time.monotonic_ns() - started_ns) / 1_000_000.0
            self.metrics.record_operation(
                operation="migrations:list",
                cache_status="BYPASS",
                duration_ms=duration_ms,
                outcome=outcome,
            )
            emit_core_audit_event(
                ctx,
                operation="migrations:list",
                cache_status="BYPASS",
                duration_ms=duration_ms,
                outcome=outcome,
            )

    def get_metrics(self, ctx: RequestContext) -> dict[str, Any]:
        """Return operational telemetry snapshot scoped behind tenant authorization check."""
        self._resolve_session_snapshot(ctx)
        return self.metrics.snapshot()

    def get_stats(self, ctx: RequestContext) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="stats",
            params={},
            max_ttl_sec=min(60, self.cache.default_ttl_sec),
            loader=lambda _snap: self.repo.get_stats(tenant_id=ctx.tenant_id, user_subject=ctx.user_subject),
        )

    def search_medicines(
        self,
        ctx: RequestContext,
        *,
        q: str | None = None,
        dosage_form: str | None = None,
        availability_status: str | None = None,
        prescription_required: bool | None = None,
        sources: Sequence[str] | None = None,
        include_abdm_live: bool | None = None,
        limit: int = 25,
        offset: int = 0,
        cursor: str | None = None,
    ) -> tuple[dict[str, Any], str]:
        decoded = decode_cursor(cursor) if cursor else None
        norm_sources = sorted({str(s).strip().lower() for s in (sources or []) if s})

        def _load(snapshot: dict[str, Any]) -> dict[str, Any]:
            res = self.search_engine.search_medicines(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                snapshot=snapshot,
                q=q,
                dosage_form=dosage_form,
                availability_status=availability_status,
                prescription_required=prescription_required,
                sources=norm_sources,
                include_abdm_live=include_abdm_live,
                limit=limit,
                offset=offset,
                decoded_cursor=decoded,
            )
            parts = res.pop("next_cursor_parts", None)
            res["next_cursor"] = encode_cursor(parts[0], parts[1]) if parts else None
            return self._enrich_payload_provenance(ctx, res)

        return self._run_cached(
            ctx=ctx,
            endpoint="medicines:search",
            params={
                "q": q,
                "dosage_form": dosage_form,
                "availability_status": availability_status,
                "prescription_required": prescription_required,
                "sources": norm_sources,
                "include_abdm_live": include_abdm_live,
                "limit": limit,
                "offset": offset,
                "cursor": cursor,
            },
            loader=_load,
        )

    def list_updated_medicines(
        self,
        ctx: RequestContext,
        *,
        since: str,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        iso_since = since[:-1] + "+00:00" if since.endswith("Z") else since
        try:
            since_dt = datetime.fromisoformat(iso_since)
        except ValueError as exc:
            raise ValidationError(f"Invalid ISO-8601 timestamp for since: {since!r}") from exc
        return self._run_cached(
            ctx=ctx,
            endpoint="medicines:updated_since",
            params={"since": since, "limit": limit, "offset": offset},
            loader=lambda _snap: self.repo.list_updated_medicines(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                since=since_dt,
                limit=limit,
                offset=offset,
            ),
        )

    def get_medicine_profile(
        self,
        ctx: RequestContext,
        *,
        identifier: str,
        include_abdm_live: bool | None = None,
    ) -> tuple[dict[str, Any], str]:
        def _load(_snap: dict[str, Any]) -> dict[str, Any] | None:
            row = self.repo.get_medicine_detail(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                identifier=identifier,
            )
            if row is not None:
                enriched = annotate_trust_metadata(row)
                enriched["entity_type"] = (
                    "BRANDED_PRODUCT"
                    if (enriched.get("branded_drug_id") or enriched.get("brand_drug_name"))
                    else "CLINICAL_DRUG"
                )
                cid = enriched.get("clinical_drug_id")
                enriched["routes"] = (
                    self.repo.get_clinical_drug_routes(
                        tenant_id=ctx.tenant_id,
                        user_subject=ctx.user_subject,
                        clinical_drug_id=str(cid),
                    )
                    if cid
                    else []
                )
                sources_bundle = self.repo.get_medicine_sources(
                    tenant_id=ctx.tenant_id,
                    user_subject=ctx.user_subject,
                    identifier=str(enriched.get("presentation_id") or identifier),
                )
                annotated_offers = annotate_collection({"items": sources_bundle.get("offers") or []})
                enriched["sources"] = annotated_offers.get("items") or []
                enriched["crosswalks"] = sources_bundle.get("crosswalks") or []
                enriched["hospital_formulary_links"] = sources_bundle.get("hospital_formulary_links") or []
                return enriched
            clean_id = identifier.strip()
            allow_live = include_abdm_live is True or (include_abdm_live is None and self.abdm.enabled)
            if allow_live and clean_id.isdigit() and 6 <= len(clean_id) <= 18:
                live = self.abdm.search_drugs(sctid=clean_id, limit=1)
                if live.items:
                    items_out = live.items
                    if self.abdm_persister is not None and self.abdm_persister.enabled:
                        items_out, persisted_count = self.abdm_persister.persist_items(items_out)
                        if persisted_count > 0:
                            self.cache.bump_catalog_epoch()
                    return items_out[0]
                if live.status == "unavailable":
                    return {"_abdm_transient_unavailable": True}
            return None

        return self._run_cached(
            ctx=ctx,
            endpoint="medicines:detail",
            params={"identifier": identifier, "include_abdm_live": include_abdm_live},
            negative_cache=True,
            not_found_message=f"Medicine presentation '{identifier}' not found.",
            loader=_load,
        )

    def batch_get_medicines(
        self,
        ctx: RequestContext,
        *,
        presentation_ids: Sequence[str],
        legacy_medicine_ids: Sequence[str],
    ) -> tuple[dict[str, Any], str]:
        pres_ids = sorted(set(presentation_ids))
        leg_ids = sorted(set(legacy_medicine_ids))
        return self._run_cached(
            ctx=ctx,
            endpoint="medicines:batch",
            params={"presentation_ids": pres_ids, "legacy_medicine_ids": leg_ids},
            loader=lambda _snap: annotate_collection(
                {
                    "items": self.repo.batch_get_medicines(
                        tenant_id=ctx.tenant_id,
                        user_subject=ctx.user_subject,
                        presentation_ids=pres_ids,
                        legacy_medicine_ids=leg_ids,
                    )
                }
            ),
        )

    def get_medicine_children(
        self,
        ctx: RequestContext,
        *,
        child_kind: ChildKind,
        identifier: str,
        limit: int = 50,
        offset: int = 0,
        interaction_type: str | None = None,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint=f"medicines:child:{child_kind}",
            params={
                "identifier": identifier,
                "limit": limit,
                "offset": offset,
                "interaction_type": interaction_type,
            },
            loader=lambda _snap: self.repo.get_medicine_child_rows(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                child_kind=child_kind,
                identifier=identifier,
                limit=limit,
                offset=offset,
                interaction_type=interaction_type,
            ),
        )

    def get_medicine_sources(
        self,
        ctx: RequestContext,
        *,
        identifier: str,
    ) -> tuple[dict[str, Any], str]:
        def _load(_snap: dict[str, Any]) -> dict[str, Any]:
            bundle = self.repo.get_medicine_sources(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                identifier=identifier,
            )
            bundle["offers"] = (annotate_collection({"items": bundle.get("offers") or []})).get("items") or []
            return bundle

        return self._run_cached(
            ctx=ctx,
            endpoint="medicines:sources",
            params={"identifier": identifier},
            loader=_load,
        )

    def get_medicine_relationships(
        self,
        ctx: RequestContext,
        *,
        identifier: str,
        relationship_types: Sequence[str] | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        clean_types = sorted({str(t).strip().upper() for t in (relationship_types or []) if str(t).strip()})
        unknown = [t for t in clean_types if t not in ALL_RELATIONSHIP_TYPES]
        if unknown:
            raise ValidationError(
                f"Invalid relationship_types: {', '.join(unknown)}. "
                f"Supported: {', '.join(ALL_RELATIONSHIP_TYPES)}."
            )
        return self._run_cached(
            ctx=ctx,
            endpoint="medicines:relationships",
            params={"identifier": identifier, "relationship_types": clean_types, "limit": limit, "offset": offset},
            loader=lambda snap: self.relationship_engine.get_relationships(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                snapshot=snap,
                identifier=identifier,
                relationship_types=clean_types,
                limit=limit,
                offset=offset,
            ),
        )

    def find_candidates(
        self,
        ctx: RequestContext,
        *,
        identifier: str,
        policy: str | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="medicines:candidates",
            params={"identifier": identifier, "policy": policy, "limit": limit, "offset": offset},
            loader=lambda snap: self.relationship_engine.resolve_candidates(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                snapshot=snap,
                identifier=identifier,
                policy_override=policy,
                limit=limit,
                offset=offset,
            ),
        )

    def map_nomenclature(
        self,
        ctx: RequestContext,
        *,
        identifier: str,
        include_abdm_live: bool | None = None,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="medicines:nomenclature",
            params={"identifier": identifier, "include_abdm_live": include_abdm_live},
            loader=lambda snap: self.relationship_engine.map_nomenclature(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                snapshot=snap,
                identifier=identifier,
                include_abdm_live=include_abdm_live,
            ),
        )

    def list_ingredients(
        self,
        ctx: RequestContext,
        *,
        q: str | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="ingredients:list",
            params={"q": q, "limit": limit, "offset": offset},
            loader=lambda _snap: self.repo.list_ingredients(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                q=q,
                limit=limit,
                offset=offset,
            ),
        )

    def search_medicines_by_ingredient(
        self,
        ctx: RequestContext,
        *,
        ingredient_identifier: str,
        strength: str | None = None,
        min_strength: str | None = None,
        max_strength: str | None = None,
        lt_strength: str | None = None,
        gt_strength: str | None = None,
        unit: str | None = None,
        sources: Sequence[str] | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        norm_sources = sorted({str(s).strip().lower() for s in (sources or []) if s})
        return self._run_cached(
            ctx=ctx,
            endpoint="ingredients:medicines",
            params={
                "ingredient_identifier": ingredient_identifier,
                "strength": strength,
                "min_strength": min_strength,
                "max_strength": max_strength,
                "lt_strength": lt_strength,
                "gt_strength": gt_strength,
                "unit": unit,
                "sources": norm_sources,
                "limit": limit,
                "offset": offset,
            },
            loader=lambda _snap: self._enrich_payload_provenance(
                ctx,
                self.search_engine.search_by_ingredient(
                    tenant_id=ctx.tenant_id,
                    user_subject=ctx.user_subject,
                    ingredient_identifier=ingredient_identifier,
                    strength=_parse_optional_decimal(strength),
                    min_strength=_parse_optional_decimal(min_strength),
                    max_strength=_parse_optional_decimal(max_strength),
                    lt_strength=_parse_optional_decimal(lt_strength),
                    gt_strength=_parse_optional_decimal(gt_strength),
                    unit=unit,
                    sources=norm_sources,
                    limit=limit,
                    offset=offset,
                ),
            ),
        )

    def search_medicines_by_composition(
        self,
        ctx: RequestContext,
        *,
        ingredients: Sequence[dict[str, Any]],
        exact_match: bool = True,
        dosage_form: str | None = None,
        sources: Sequence[str] | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        norm_sources = sorted({str(s).strip().lower() for s in (sources or []) if s})
        return self._run_cached(
            ctx=ctx,
            endpoint="medicines:composition",
            params={
                "ingredients": list(ingredients),
                "exact_match": exact_match,
                "dosage_form": dosage_form,
                "sources": norm_sources,
                "limit": limit,
                "offset": offset,
            },
            loader=lambda _snap: self._enrich_payload_provenance(
                ctx,
                self.search_engine.search_by_composition(
                    tenant_id=ctx.tenant_id,
                    user_subject=ctx.user_subject,
                    ingredients=ingredients,
                    exact_match=exact_match,
                    dosage_form=dosage_form,
                    sources=norm_sources,
                    limit=limit,
                    offset=offset,
                ),
            ),
        )

    def check_regimen_safety(
        self,
        ctx: RequestContext,
        *,
        presentation_ids: Sequence[str] = (),
        clinical_drug_ids: Sequence[str] = (),
        ingredient_ids: Sequence[str] = (),
        patient_flags: Sequence[str] = (),
    ) -> tuple[dict[str, Any], str]:
        pres = sorted(set(presentation_ids))
        cds = sorted(set(clinical_drug_ids))
        ings = sorted(set(ingredient_ids))
        flags = sorted({str(f).strip().lower() for f in patient_flags if str(f).strip()})
        return self._run_cached(
            ctx=ctx,
            endpoint="clinical:check_regimen",
            params={
                "presentation_ids": pres,
                "clinical_drug_ids": cds,
                "ingredient_ids": ings,
                "patient_flags": flags,
            },
            loader=lambda _snap: self._enrich_payload_provenance(
                ctx,
                self.clinical_rules.check_regimen_safety(
                    tenant_id=ctx.tenant_id,
                    user_subject=ctx.user_subject,
                    presentation_ids=pres,
                    clinical_drug_ids=cds,
                    ingredient_ids=ings,
                    patient_flags=flags,
                ),
            ),
        )

    def autocomplete_medicines(
        self,
        ctx: RequestContext,
        *,
        q: str,
        sources: Sequence[str] | None = None,
        limit: int = 10,
    ) -> tuple[dict[str, Any], str]:
        norm_sources = sorted({str(s).strip().lower() for s in (sources or []) if s})
        return self._run_cached(
            ctx=ctx,
            endpoint="medicines:autocomplete",
            params={"q": q, "sources": norm_sources, "limit": limit},
            loader=lambda snap: self.repo.autocomplete_medicines(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                q=q,
                sources=norm_sources,
                fuzzy_threshold=self.config.fuzzy_similarity_threshold,
                show_unverified_crosswalks=bool(snap.get("show_unverified_crosswalks", False)),
                limit=limit,
            ),
        )

    def get_medicine_substitutes(
        self,
        ctx: RequestContext,
        *,
        identifier: str,
        policy: str | None = None,
        only_in_stock: bool = False,
        limit: int = 25,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="medicines:substitutes",
            params={
                "identifier": identifier,
                "policy": policy,
                "only_in_stock": only_in_stock,
                "limit": limit,
                "offset": offset,
            },
            loader=lambda snap: self._enrich_payload_provenance(
                ctx,
                annotate_collection(
                    self.repo.get_medicine_substitutes(
                        tenant_id=ctx.tenant_id,
                        user_subject=ctx.user_subject,
                        identifier=identifier,
                        policy=policy or str(snap.get("candidate_matching_policy") or "strict_clinical_drug"),
                        only_in_stock=only_in_stock,
                        limit=limit,
                        offset=offset,
                    )
                ),
            ),
        )

    def batch_medicine_substitutes(
        self,
        ctx: RequestContext,
        *,
        identifiers: Sequence[str],
        policy: str | None = None,
        only_in_stock: bool = False,
        limit_per_medicine: int = 5,
    ) -> tuple[dict[str, Any], str]:
        clean_ids = [str(i).strip() for i in identifiers if str(i).strip()]

        def _load(snap: dict[str, Any]) -> dict[str, Any]:
            eff_policy = policy or str(snap.get("candidate_matching_policy") or "strict_clinical_drug")
            results: list[dict[str, Any]] = []
            for ident in clean_ids:
                try:
                    sub = self.repo.get_medicine_substitutes(
                        tenant_id=ctx.tenant_id,
                        user_subject=ctx.user_subject,
                        identifier=ident,
                        policy=eff_policy,
                        only_in_stock=only_in_stock,
                        limit=limit_per_medicine,
                        offset=0,
                    )
                    results.append({"identifier": ident, "found": True, **sub})
                except NotFoundError as exc:
                    results.append({"identifier": ident, "found": False, "error": str(exc)})
            return {"items": results, "policy_applied": eff_policy}

        return self._run_cached(
            ctx=ctx,
            endpoint="medicines:substitutes:batch",
            params={
                "identifiers": clean_ids,
                "policy": policy,
                "only_in_stock": only_in_stock,
                "limit_per_medicine": limit_per_medicine,
            },
            loader=_load,
        )

    def list_clinical_drugs(
        self,
        ctx: RequestContext,
        *,
        q: str | None = None,
        dosage_form: str | None = None,
        route: str | None = None,
        release_characteristic: str | None = None,
        ingredient_count: int | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="clinical_drugs:list",
            params={
                "q": q,
                "dosage_form": dosage_form,
                "route": route,
                "release_characteristic": release_characteristic,
                "ingredient_count": ingredient_count,
                "limit": limit,
                "offset": offset,
            },
            loader=lambda _snap: self.repo.list_clinical_drugs(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                q=q,
                dosage_form=dosage_form,
                route=route,
                release_characteristic=release_characteristic,
                ingredient_count=ingredient_count,
                limit=limit,
                offset=offset,
            ),
        )

    def get_clinical_drug_profile(
        self,
        ctx: RequestContext,
        *,
        identifier: str,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="clinical_drugs:detail",
            params={"identifier": identifier},
            loader=lambda _snap: self.repo.get_clinical_drug_detail(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                identifier=identifier,
            ),
        )

    def get_clinical_drug_presentations(
        self,
        ctx: RequestContext,
        *,
        identifier: str,
        sources: Sequence[str] | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        norm_sources = sorted({str(s).strip().lower() for s in (sources or []) if s})
        return self._run_cached(
            ctx=ctx,
            endpoint="clinical_drugs:presentations",
            params={"identifier": identifier, "sources": norm_sources, "limit": limit, "offset": offset},
            loader=lambda _snap: annotate_collection(
                self.repo.get_clinical_drug_presentations(
                    tenant_id=ctx.tenant_id,
                    user_subject=ctx.user_subject,
                    identifier=identifier,
                    sources=norm_sources,
                    limit=limit,
                    offset=offset,
                )
            ),
        )

    def check_prescription(
        self,
        ctx: RequestContext,
        *,
        current_presentation_ids: Sequence[str] = (),
        current_clinical_drug_ids: Sequence[str] = (),
        current_ingredient_ids: Sequence[str] = (),
        proposed_presentation_ids: Sequence[str] = (),
        proposed_clinical_drug_ids: Sequence[str] = (),
        proposed_ingredient_ids: Sequence[str] = (),
        patient_flags: Sequence[str] = (),
        allergy_ingredients: Sequence[str] = (),
        include_ingredient_safety: bool = True,
    ) -> tuple[dict[str, Any], str]:
        c_pres = sorted(set(current_presentation_ids))
        c_cds = sorted(set(current_clinical_drug_ids))
        c_ings = sorted(set(current_ingredient_ids))
        p_pres = sorted(set(proposed_presentation_ids))
        p_cds = sorted(set(proposed_clinical_drug_ids))
        p_ings = sorted(set(proposed_ingredient_ids))
        flags = sorted({str(f).strip().lower() for f in patient_flags if str(f).strip()})
        allergies = sorted({str(a).strip().lower() for a in allergy_ingredients if str(a).strip()})
        return self._run_cached(
            ctx=ctx,
            endpoint="clinical:check_prescription",
            params={
                "c_pres": c_pres,
                "c_cds": c_cds,
                "c_ings": c_ings,
                "p_pres": p_pres,
                "p_cds": p_cds,
                "p_ings": p_ings,
                "flags": flags,
                "allergies": allergies,
                "include_ingredient_safety": include_ingredient_safety,
            },
            loader=lambda _snap: self._enrich_payload_provenance(
                ctx,
                self.clinical_rules.check_prescription(
                    tenant_id=ctx.tenant_id,
                    user_subject=ctx.user_subject,
                    current_presentation_ids=c_pres,
                    current_clinical_drug_ids=c_cds,
                    current_ingredient_ids=c_ings,
                    proposed_presentation_ids=p_pres,
                    proposed_clinical_drug_ids=p_cds,
                    proposed_ingredient_ids=p_ings,
                    patient_flags=flags,
                    allergy_ingredients=allergies,
                    include_ingredient_safety=include_ingredient_safety,
                ),
            ),
        )

    def get_ingredient_profile(
        self,
        ctx: RequestContext,
        *,
        identifier: str,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="ingredients:detail",
            params={"identifier": identifier},
            loader=lambda _snap: self.repo.get_ingredient_detail(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                identifier=identifier,
            ),
        )

    def get_ingredient_safety_advice(
        self,
        ctx: RequestContext,
        *,
        identifier: str,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="ingredients:safety_advice",
            params={"identifier": identifier, "limit": limit, "offset": offset},
            loader=lambda _snap: self.repo.get_ingredient_safety_advice(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                identifier=identifier,
                limit=limit,
                offset=offset,
            ),
        )

    def list_dose_forms(
        self,
        ctx: RequestContext,
        *,
        q: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="reference:dose_forms",
            params={"q": q, "limit": limit, "offset": offset},
            loader=lambda _snap: self.repo.list_dose_forms(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                q=q,
                limit=limit,
                offset=offset,
            ),
        )

    def list_routes(
        self,
        ctx: RequestContext,
        *,
        q: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="reference:routes",
            params={"q": q, "limit": limit, "offset": offset},
            loader=lambda _snap: self.repo.list_routes(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                q=q,
                limit=limit,
                offset=offset,
            ),
        )

    def list_brand_families(
        self,
        ctx: RequestContext,
        *,
        q: str | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="brand_families:list",
            params={"q": q, "limit": limit, "offset": offset},
            loader=lambda _snap: self.repo.list_brand_families(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                q=q,
                limit=limit,
                offset=offset,
            ),
        )

    def get_brand_family_medicines(
        self,
        ctx: RequestContext,
        *,
        identifier: str,
        limit: int = 25,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="brand_families:medicines",
            params={"identifier": identifier, "limit": limit, "offset": offset},
            loader=lambda _snap: self.repo.get_brand_family_medicines(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                identifier=identifier,
                limit=limit,
                offset=offset,
            ),
        )

    def lookup_snomed_concept(
        self,
        ctx: RequestContext,
        *,
        sctid: str,
        include_abdm_live: bool | None = None,
        include_snowstorm_live: bool | None = None,
    ) -> tuple[dict[str, Any], str]:
        def _load(_snap: dict[str, Any]) -> dict[str, Any]:
            res = self.repo.lookup_snomed_concept(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                sctid=sctid,
            )
            use_abdm = include_abdm_live is True or (
                include_abdm_live is None and self.abdm.enabled and not res["found"]
            )
            if not res["found"] and use_abdm and self.abdm.enabled:
                live = self.abdm.search_drugs(sctid=res["sctid"], limit=5)
                res["abdm_live_status"] = live.status
                res["abdm_live_matches"] = live.items
            else:
                res["abdm_live_status"] = "disabled" if not self.abdm.enabled else "skipped"
                res["abdm_live_matches"] = []

            use_snowstorm = (
                include_snowstorm_live is True
                or (include_snowstorm_live is None and self.snowstorm.enabled and not res["found"])
            )
            if use_snowstorm and self.snowstorm.enabled:
                sn = self.snowstorm.lookup_concept(res["sctid"])
                res["snowstorm_live_status"] = sn.status
                res["snowstorm_concept"] = sn.concept
            else:
                res["snowstorm_live_status"] = "disabled" if not self.snowstorm.enabled else "skipped"
                res["snowstorm_concept"] = None
            return res

        return self._run_cached(
            ctx=ctx,
            endpoint="terminology:snomed",
            params={
                "sctid": sctid,
                "include_abdm_live": include_abdm_live,
                "include_snowstorm_live": include_snowstorm_live,
            },
            loader=_load,
        )

    def search_snomed_concepts(
        self,
        ctx: RequestContext,
        *,
        term: str,
        active_only: bool = True,
        limit: int = 10,
    ) -> tuple[dict[str, Any], str]:
        def _load(_snap: dict[str, Any]) -> dict[str, Any]:
            sn = self.snowstorm.search_concepts(term, active_only=active_only, limit=limit)
            return {
                "term": term,
                "active_only": active_only,
                "snowstorm_status": sn.status,
                "detail": sn.detail,
                "items": list(sn.items),
            }

        return self._run_cached(
            ctx=ctx,
            endpoint="terminology:snomed_search",
            params={"term": term, "active_only": active_only, "limit": limit},
            loader=_load,
        )

    def list_crosswalks(
        self,
        ctx: RequestContext,
        *,
        verification_status: str | None = None,
        entity_type: str | None = None,
        source_code: str | None = None,
        max_confidence: str | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="terminology:crosswalks",
            params={
                "verification_status": verification_status,
                "entity_type": entity_type,
                "source_code": source_code,
                "max_confidence": max_confidence,
                "limit": limit,
                "offset": offset,
            },
            loader=lambda _snap: self.repo.list_crosswalks(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                verification_status=verification_status,
                entity_type=entity_type,
                source_code=source_code,
                max_confidence=_parse_optional_decimal(max_confidence),
                limit=limit,
                offset=offset,
            ),
        )

    def get_hospital_formulary_detail(
        self,
        ctx: RequestContext,
        *,
        formulary_id: str,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="hospital:formulary:detail",
            params={"formulary_id": formulary_id},
            loader=lambda _snap: self.repo.get_hospital_formulary_detail(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                formulary_id=formulary_id,
            ),
        )

    def list_hospital_stock_alerts(
        self,
        ctx: RequestContext,
        *,
        statuses: Sequence[str] | None = None,
        max_stock_qty: str | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        norm_st = sorted({str(s).strip().lower() for s in (statuses or []) if str(s).strip()})
        return self._run_cached(
            ctx=ctx,
            endpoint="hospital:stock_alerts",
            params={"statuses": norm_st, "max_stock_qty": max_stock_qty, "limit": limit, "offset": offset},
            loader=lambda _snap: self.repo.list_hospital_stock_alerts(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                statuses=norm_st,
                max_stock_qty=_parse_optional_decimal(max_stock_qty),
                limit=limit,
                offset=offset,
            ),
        )

    def list_hospital_aliases(
        self,
        ctx: RequestContext,
        *,
        q: str | None = None,
        formulary_id: str | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="hospital:aliases",
            params={"q": q, "formulary_id": formulary_id, "limit": limit, "offset": offset},
            loader=lambda _snap: self.repo.list_hospital_aliases(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                q=q,
                formulary_id=formulary_id,
                limit=limit,
                offset=offset,
            ),
        )

    def list_sources(self, ctx: RequestContext) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="sources:list",
            params={},
            loader=lambda _snap: {"items": self.repo.list_sources(tenant_id=ctx.tenant_id, user_subject=ctx.user_subject)},
        )

    def get_hospital_settings(self, ctx: RequestContext) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="hospital:settings",
            params={},
            loader=lambda _snap: self.repo.get_hospital_settings(tenant_id=ctx.tenant_id, user_subject=ctx.user_subject),
        )

    def list_audit_events(
        self,
        ctx: RequestContext,
        *,
        event_category: str | None = None,
        entity_type: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="audit:events",
            params={"event_category": event_category, "entity_type": entity_type, "limit": limit, "offset": offset},
            loader=lambda _snap: self.repo.list_audit_events(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                event_category=event_category,
                entity_type=entity_type,
                limit=limit,
                offset=offset,
            ),
        )

    def list_medicine_audit_log(
        self,
        ctx: RequestContext,
        *,
        entity_table: str | None = None,
        entity_uuid: str | None = None,
        operation: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="audit:medicine_changes",
            params={"entity_table": entity_table, "entity_uuid": entity_uuid, "operation": operation, "limit": limit, "offset": offset},
            loader=lambda _snap: self.repo.list_medicine_audit_log(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                entity_table=entity_table,
                entity_uuid=entity_uuid,
                operation=operation,
                limit=limit,
                offset=offset,
            ),
        )

    def list_crosswalk_history(
        self,
        ctx: RequestContext,
        *,
        crosswalk_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="audit:crosswalk_history",
            params={"crosswalk_id": crosswalk_id, "limit": limit, "offset": offset},
            loader=lambda _snap: self.repo.list_crosswalk_history(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                crosswalk_id=crosswalk_id,
                limit=limit,
                offset=offset,
            ),
        )

    def get_ingredient_interactions(
        self,
        ctx: RequestContext,
        *,
        ingredient_a: str,
        ingredient_b: str | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="interactions:ingredients",
            params={"ingredient_a": ingredient_a, "ingredient_b": ingredient_b, "limit": limit, "offset": offset},
            loader=lambda _snap: self.repo.get_ingredient_interactions(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                ingredient_a=ingredient_a,
                ingredient_b=ingredient_b,
                limit=limit,
                offset=offset,
            ),
        )

    def search_drug_interactions(
        self,
        ctx: RequestContext,
        *,
        drug: str | None = None,
        severity: str | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="interactions:drugs",
            params={"drug": drug, "severity": severity, "limit": limit, "offset": offset},
            loader=lambda _snap: self.repo.search_drug_interactions(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                drug=drug,
                severity=severity,
                limit=limit,
                offset=offset,
            ),
        )

    def search_safety_interactions(
        self,
        ctx: RequestContext,
        *,
        interaction_type: str | None = None,
        status: str | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="interactions:safety",
            params={"interaction_type": interaction_type, "status": status, "limit": limit, "offset": offset},
            loader=lambda _snap: self.repo.search_safety_interactions(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                interaction_type=interaction_type,
                status=status,
                limit=limit,
                offset=offset,
            ),
        )

    def list_parties(
        self,
        ctx: RequestContext,
        *,
        role: str | None = None,
        q: str | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="parties:list",
            params={"role": role, "q": q, "limit": limit, "offset": offset},
            loader=lambda _snap: self.repo.list_parties(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                role=role,
                q=q,
                limit=limit,
                offset=offset,
            ),
        )

    def medicines_by_party(
        self,
        ctx: RequestContext,
        *,
        party_name: str,
        role: str | None = None,
        sources: Sequence[str] | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        norm_sources = sorted({str(s).strip().lower() for s in (sources or []) if s})
        return self._run_cached(
            ctx=ctx,
            endpoint="parties:medicines",
            params={"party_name": party_name, "role": role, "sources": norm_sources, "limit": limit, "offset": offset},
            loader=lambda _snap: annotate_collection(
                self.repo.medicines_by_party(
                    tenant_id=ctx.tenant_id,
                    user_subject=ctx.user_subject,
                    party_name=party_name,
                    role=role,
                    sources=norm_sources,
                    limit=limit,
                    offset=offset,
                )
            ),
        )

    def list_hospital_formulary(
        self,
        ctx: RequestContext,
        *,
        q: str | None = None,
        availability_status: str | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> tuple[dict[str, Any], str]:
        return self._run_cached(
            ctx=ctx,
            endpoint="hospital:formulary",
            params={"q": q, "availability_status": availability_status, "limit": limit, "offset": offset},
            max_ttl_sec=min(30, self.cache.default_ttl_sec),
            loader=lambda _snap: self.repo.list_hospital_formulary(
                tenant_id=ctx.tenant_id,
                user_subject=ctx.user_subject,
                q=q,
                availability_status=availability_status,
                limit=limit,
                offset=offset,
            ),
        )

    def invalidate_cache(
        self,
        ctx: RequestContext,
        *,
        scope: str,
        target_id: str | None = None,
    ) -> dict[str, Any]:
        started_ns = time.monotonic_ns()
        outcome = "error"
        try:
            self._resolve_session_snapshot(ctx)
            if not self.cache.enabled:
                outcome = "ok"
                return {
                    "invalidated": False,
                    "cache_enabled": False,
                    "scope": scope,
                    "target_id": target_id,
                    "new_epoch": None,
                }

            new_epoch: int | None
            if scope == "catalog":
                new_epoch = self.cache.bump_catalog_epoch()
            elif scope == "tenant":
                if not target_id:
                    raise ValidationError("target_id is required when scope='tenant'")
                new_epoch = self.cache.bump_tenant_epoch(target_id)
            elif scope == "source":
                if not target_id:
                    raise ValidationError("target_id is required when scope='source'")
                self.cache.bump_source_epoch(target_id)
                new_epoch = self.cache.bump_catalog_epoch()
            else:
                raise ValidationError(f"Invalid invalidation scope: {scope!r}")

            outcome = "ok"
            return {
                "invalidated": new_epoch is not None,
                "cache_enabled": True,
                "scope": scope,
                "target_id": target_id,
                "new_epoch": new_epoch,
            }
        finally:
            duration_ms = (time.monotonic_ns() - started_ns) / 1_000_000.0
            self.metrics.record_operation(
                operation=f"cache:invalidate:{scope}",
                cache_status="BYPASS",
                duration_ms=duration_ms,
                outcome=outcome,
            )
            emit_core_audit_event(
                ctx,
                operation=f"cache:invalidate:{scope}",
                cache_status="BYPASS",
                duration_ms=duration_ms,
                outcome=outcome,
                metadata={"target_id": target_id},
            )
