"""Pharma Gold v2 Standalone Medicine Intelligence Core package."""

from pharma_core.abdm_client import AbdmHybridClient, AbdmLiveResult
from pharma_core.abdm_persistence import AbdmLivePersister
from pharma_core.audit import emit_core_audit_event
from pharma_core.cache import (
    CacheResult,
    RedisCacheManager,
    RedisCircuitBreaker,
    compute_entitlement_fingerprint,
    compute_safe_ttl,
    get_shared_redis_circuit_breaker,
)
from pharma_core.clinical_rules import ClinicalRulesEngine
from pharma_core.context import (
    ApiKeyEntry,
    CoreConfig,
    RequestContext,
    Role,
    assert_safe_identifier,
    create_pg_pool,
    create_redis_client,
    create_writeback_pg_pool,
    load_core_config,
    load_local_env,
    parse_api_keys,
)
from pharma_core.engine import MedicineIntelligenceEngine
from pharma_core.errors import (
    AppError,
    GatewayTimeoutError,
    NotFoundError,
    PermissionDeniedError,
    RateLimitExceededError,
    ServiceUnavailableError,
    UnauthenticatedError,
    ValidationError,
    format_pydantic_error,
    map_exception_to_http,
)
from pharma_core.metrics import CoreMetricsCollector
from pharma_core.normalization import (
    ParsedSearchQuery,
    clamp_pagination,
    decode_cursor,
    encode_cursor,
    mass_unit_factor_to_mg,
    normalize_strength_unit,
    parse_search_query,
    parse_uuid_or_none,
    escape_like,
    string_similarity,
    to_json_safe,
    to_mg,
)
from pharma_core.rate_limit import RateLimiter
from pharma_core.relationship_engine import ALL_RELATIONSHIP_TYPES, RelationshipIntelligenceEngine
from pharma_core.repository import ChildKind, GoldV2Repository, PoolQueryable, Queryable
from pharma_core.search_engine import SearchIntelligenceEngine
from pharma_core.security import AuthPrincipal, authenticate_headers, authorize_principal
from pharma_core.trust_freshness import annotate_collection, annotate_trust_metadata

__all__ = [
    "ALL_RELATIONSHIP_TYPES",
    "AbdmHybridClient",
    "AbdmLivePersister",
    "AbdmLiveResult",
    "ApiKeyEntry",
    "AppError",
    "AuthPrincipal",
    "CacheResult",
    "ChildKind",
    "ClinicalRulesEngine",
    "CoreConfig",
    "CoreMetricsCollector",
    "GatewayTimeoutError",
    "GoldV2Repository",
    "MedicineIntelligenceEngine",
    "NotFoundError",
    "ParsedSearchQuery",
    "PermissionDeniedError",
    "PoolQueryable",
    "Queryable",
    "RateLimitExceededError",
    "RateLimiter",
    "RedisCacheManager",
    "RedisCircuitBreaker",
    "RelationshipIntelligenceEngine",
    "RequestContext",
    "Role",
    "SearchIntelligenceEngine",
    "ServiceUnavailableError",
    "UnauthenticatedError",
    "ValidationError",
    "annotate_collection",
    "annotate_trust_metadata",
    "assert_safe_identifier",
    "authenticate_headers",
    "authorize_principal",
    "clamp_pagination",
    "compute_entitlement_fingerprint",
    "compute_safe_ttl",
    "create_pg_pool",
    "create_redis_client",
    "decode_cursor",
    "encode_cursor",
    "emit_core_audit_event",
    "escape_like",
    "format_pydantic_error",
    "load_core_config",
    "load_local_env",
    "map_exception_to_http",
    "mass_unit_factor_to_mg",
    "normalize_strength_unit",
    "parse_api_keys",
    "parse_search_query",
    "parse_uuid_or_none",
    "string_similarity",
    "to_json_safe",
    "to_mg",
]
