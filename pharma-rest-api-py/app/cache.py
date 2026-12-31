"""Re-exports RedisCacheManager and TTL/fingerprint helpers from pharma_core."""

from pharma_core.cache import (
    CacheResult,
    RedisCacheManager,
    RedisCircuitBreaker,
    compute_entitlement_fingerprint,
    compute_safe_ttl,
    get_shared_redis_circuit_breaker,
)

__all__ = [
    "CacheResult",
    "RedisCacheManager",
    "RedisCircuitBreaker",
    "compute_entitlement_fingerprint",
    "compute_safe_ttl",
    "get_shared_redis_circuit_breaker",
]
