"""Tenant- and entitlement-safe Redis cache manager with O(1) epoch invalidation and fail-safe fallback."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import logging
from typing import Any, Callable
import uuid

from redis.exceptions import RedisError

from pharma_core.normalization import to_json_safe

logger = logging.getLogger(__name__)

_LUA_RELEASE_LOCK = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""


@dataclass(frozen=True)
class CacheResult:
    value: Any | None
    status: str  # "HIT" | "MISS" | "BYPASS" | "DEGRADED"


def _stable_hash(payload: Any) -> str:
    encoded = json.dumps(to_json_safe(payload), sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()[:24]


def compute_entitlement_fingerprint(snapshot: dict[str, Any]) -> str:
    """Compute deterministic hash of active user classifications, policy flags, and entitled sources."""
    canon = {
        "member_cls": sorted(snapshot.get("member_classifications") or []),
        "show_unverified": bool(snapshot.get("show_unverified_crosswalks", False)),
        "cand_policy": str(snapshot.get("candidate_matching_policy") or "strict_clinical_drug"),
        "sources": sorted(
            (
                str(src.get("source_id")),
                tuple(sorted(src.get("allowed_classifications") or [])),
                bool(src.get("clinical_display_allowed", True)),
                bool(src.get("commercial_display_allowed", True)),
            )
            for src in (snapshot.get("entitled_sources") or [])
        ),
    }
    return _stable_hash(canon)


def compute_safe_ttl(
    default_ttl_sec: int,
    *,
    tenant_ttl_hours: int | None = None,
    iso_expiries: list[str | None] | None = None,
    now_fn: Callable[[], datetime] | None = None,
) -> int:
    """Clamp Redis TTL to earliest of default, tenant freshness policy, licenses, entitlements, and offers."""
    ttl = max(1, int(default_ttl_sec))
    if tenant_ttl_hours is not None and tenant_ttl_hours > 0:
        ttl = min(ttl, int(tenant_ttl_hours) * 3600)

    if iso_expiries:
        now = (now_fn or (lambda: datetime.now(timezone.utc)))()
        for raw in iso_expiries:
            if not raw:
                continue
            try:
                candidate = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
                if candidate.tzinfo is None:
                    candidate = candidate.replace(tzinfo=timezone.utc)
                remaining = int((candidate - now).total_seconds())
                if remaining <= 0:
                    return 0
                ttl = min(ttl, remaining)
            except ValueError:
                continue
    return max(0, ttl)


class RedisCacheManager:
    """Fail-safe, epoch-versioned Redis cache enforcing strict tenant & entitlement isolation."""

    def __init__(
        self,
        redis_client: Any = None,
        *,
        key_prefix: str = "pharma:v2",
        default_ttl_sec: int = 300,
        auth_snapshot_ttl_sec: int = 30,
        negative_ttl_sec: int = 300,
    ) -> None:
        self._redis = redis_client
        self._prefix = key_prefix.rstrip(":")
        self.default_ttl_sec = default_ttl_sec
        self.auth_snapshot_ttl_sec = auth_snapshot_ttl_sec
        self.negative_ttl_sec = negative_ttl_sec

    @property
    def enabled(self) -> bool:
        return self._redis is not None

    def ping(self) -> tuple[bool, str | None]:
        if self._redis is None:
            return False, "Redis disabled or unconfigured."
        try:
            ok = bool(self._redis.ping())
            return ok, None if ok else "Redis ping returned false."
        except (RedisError, OSError) as exc:
            return False, str(exc)

    def _epoch_catalog_key(self) -> str:
        return f"{self._prefix}:ver:catalog"

    def _epoch_tenant_key(self, tenant_id: str) -> str:
        return f"{self._prefix}:ver:tenant:{tenant_id}"

    def _epoch_source_key(self, source_id: str) -> str:
        return f"{self._prefix}:ver:source:{source_id}"

    def get_epochs(self, tenant_id: str) -> tuple[int, int] | None:
        """Fetch (catalog_epoch, tenant_epoch). Missing keys start at 0 so first INCR bumps cleanly to 1."""
        if self._redis is None:
            return None
        try:
            raw_cat, raw_ten = self._redis.mget(
                self._epoch_catalog_key(),
                self._epoch_tenant_key(tenant_id),
            )
            cat_ep = int(raw_cat) if raw_cat is not None else 0
            ten_ep = int(raw_ten) if raw_ten is not None else 0
            return cat_ep, ten_ep
        except (RedisError, OSError, ValueError, TypeError) as exc:
            logger.warning("Redis get_epochs degraded: %s", exc)
            return None

    def bump_catalog_epoch(self) -> int | None:
        if self._redis is None:
            return None
        try:
            return int(self._redis.incr(self._epoch_catalog_key()))
        except (RedisError, OSError) as exc:
            logger.warning("Redis bump_catalog_epoch failed: %s", exc)
            return None

    def bump_tenant_epoch(self, tenant_id: str) -> int | None:
        if self._redis is None:
            return None
        try:
            return int(self._redis.incr(self._epoch_tenant_key(tenant_id)))
        except (RedisError, OSError) as exc:
            logger.warning("Redis bump_tenant_epoch failed: %s", exc)
            return None

    def bump_source_epoch(self, source_id: str) -> int | None:
        if self._redis is None:
            return None
        try:
            return int(self._redis.incr(self._epoch_source_key(source_id)))
        except (RedisError, OSError) as exc:
            logger.warning("Redis bump_source_epoch failed: %s", exc)
            return None

    def _auth_key(self, tenant_id: str, user_subject: str, tenant_epoch: int) -> str:
        sub_hash = hashlib.sha256(user_subject.encode("utf-8")).hexdigest()[:24]
        return f"{self._prefix}:auth:t:{tenant_id}:tv:{tenant_epoch}:u:{sub_hash}"

    def get_auth_snapshot(self, tenant_id: str, user_subject: str) -> dict[str, Any] | None:
        epochs = self.get_epochs(tenant_id)
        if epochs is None or self._redis is None:
            return None
        _, ten_ep = epochs
        try:
            raw = self._redis.get(self._auth_key(tenant_id, user_subject, ten_ep))
            if not raw:
                return None
            return json.loads(raw)
        except (RedisError, OSError, ValueError) as exc:
            logger.warning("Redis get_auth_snapshot degraded: %s", exc)
            return None

    def set_auth_snapshot(self, tenant_id: str, user_subject: str, snapshot: dict[str, Any]) -> None:
        epochs = self.get_epochs(tenant_id)
        if epochs is None or self._redis is None:
            return
        _, ten_ep = epochs
        ttl = compute_safe_ttl(
            self.auth_snapshot_ttl_sec,
            iso_expiries=snapshot.get("expiry_timestamps"),
        )
        if ttl <= 0:
            return
        try:
            self._redis.setex(
                self._auth_key(tenant_id, user_subject, ten_ep),
                ttl,
                json.dumps(to_json_safe(snapshot), separators=(",", ":")),
            )
        except (RedisError, OSError) as exc:
            logger.warning("Redis set_auth_snapshot degraded: %s", exc)

    def get_raw_value(self, key: str) -> str | None:
        if self._redis is None:
            return None
        try:
            return self._redis.get(f"{self._prefix}:raw:{key}")
        except (RedisError, OSError) as exc:
            logger.warning("Redis get_raw_value degraded: %s", exc)
            return None

    def set_raw_value(self, key: str, value: str, *, ttl_sec: int) -> bool:
        if self._redis is None or ttl_sec <= 0:
            return False
        try:
            self._redis.setex(f"{self._prefix}:raw:{key}", int(ttl_sec), value)
            return True
        except (RedisError, OSError) as exc:
            logger.warning("Redis set_raw_value degraded: %s", exc)
            return False

    def build_scoped_key(
        self,
        *,
        tenant_id: str,
        ent_fingerprint: str,
        catalog_epoch: int,
        tenant_epoch: int,
        endpoint: str,
        params: dict[str, Any],
    ) -> str:
        qhash = _stable_hash(params)
        return (
            f"{self._prefix}:resp:t:{tenant_id}:tv:{tenant_epoch}:cv:{catalog_epoch}"
            f":efp:{ent_fingerprint}:{endpoint}:{qhash}"
        )

    def get_cached_json(self, key: str) -> CacheResult:
        if self._redis is None:
            return CacheResult(None, "BYPASS")
        try:
            raw = self._redis.get(key)
            if raw is None:
                return CacheResult(None, "MISS")
            return CacheResult(json.loads(raw), "HIT")
        except (RedisError, OSError, ValueError) as exc:
            logger.warning("Redis get_cached_json degraded: %s", exc)
            return CacheResult(None, "DEGRADED")

    def set_cached_json(self, key: str, value: Any, *, ttl_sec: int) -> bool:
        if self._redis is None or ttl_sec <= 0:
            return False
        try:
            self._redis.setex(
                key,
                int(ttl_sec),
                json.dumps(to_json_safe(value), separators=(",", ":")),
            )
            return True
        except (RedisError, OSError) as exc:
            logger.warning("Redis set_cached_json degraded: %s", exc)
            return False

    def acquire_refresh_lock(self, resource_key: str, *, ttl_sec: int = 30) -> str | None:
        """Single-flight distributed lock for live external fallback (e.g., ABDM API)."""
        if self._redis is None:
            return None
        token = str(uuid.uuid4())
        lock_key = f"{self._prefix}:lock:{resource_key}"
        try:
            acquired = self._redis.set(lock_key, token, nx=True, ex=max(1, int(ttl_sec)))
            return token if acquired else None
        except (RedisError, OSError) as exc:
            logger.warning("Redis acquire_refresh_lock degraded: %s", exc)
            return None

    def release_refresh_lock(self, resource_key: str, token: str | None) -> None:
        if self._redis is None or not token:
            return
        lock_key = f"{self._prefix}:lock:{resource_key}"
        try:
            self._redis.eval(_LUA_RELEASE_LOCK, 1, lock_key, token)
        except (RedisError, OSError) as exc:
            logger.warning("Redis release_refresh_lock degraded: %s", exc)
