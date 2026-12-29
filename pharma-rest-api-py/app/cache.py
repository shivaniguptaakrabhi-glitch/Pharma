"""Re-exports RedisCacheManager and TTL/fingerprint helpers from pharma_core."""

from pharma_core.cache import (
    CacheResult,
    RedisCacheManager,
    compute_entitlement_fingerprint,
    compute_safe_ttl,
)

__all__ = [
    "CacheResult",
    "RedisCacheManager",
    "compute_entitlement_fingerprint",
    "compute_safe_ttl",
]
