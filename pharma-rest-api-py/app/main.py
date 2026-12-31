"""FastAPI application factory, lifecycle management (PG pool + Redis + Intelligence Core), and uvicorn entrypoint."""

from __future__ import annotations

from contextlib import asynccontextmanager
import logging

from fastapi import FastAPI
from fastapi.routing import APIRoute
import uvicorn

from app.cache import RedisCacheManager, RedisCircuitBreaker
from app.config import AppConfig, create_pg_pool, create_redis_client, load_config
from app.middleware import register_middleware_and_handlers
from app.rate_limit import RateLimiter
from app.repositories.gold_v2_repository import GoldV2Repository, PoolQueryable
from app.routes import audit, clinical, clinical_drugs, discovery, health, hospital, medicines, terminology
from app.service import PharmaRestService
from pharma_core.abdm_client import AbdmHybridClient
from pharma_core.abdm_persistence import AbdmLivePersister
from pharma_core.context import create_writeback_pg_pool

logger = logging.getLogger(__name__)


def _configure_logging() -> None:
    root = logging.getLogger()
    if not root.handlers:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        )


def _unique_operation_id(route: APIRoute) -> str:
    methods = "_".join(sorted(route.methods or [])).lower() or "get"
    return f"{methods}_{route.path_format}".replace("/", "_").strip("_")


def create_app(
    config: AppConfig | None = None,
    *,
    repo: GoldV2Repository | None = None,
    cache: RedisCacheManager | None = None,
    rate_limiter: RateLimiter | None = None,
    abdm_client: AbdmHybridClient | None = None,
) -> FastAPI:
    """Create configured FastAPI app wired to pharma_core.MedicineIntelligenceEngine."""
    _configure_logging()
    cfg = config or load_config()

    @asynccontextmanager
    async def lifespan(fastapi_app: FastAPI):
        if not cfg.auth_required:
            logger.warning(
                "AUTH_REQUIRED=false: unauthenticated reader requests allowed when X-Tenant-ID is provided and auth headers are absent."
            )
        if cfg.jwt_secret and len(cfg.jwt_secret) < 32:
            logger.warning("JWT_SECRET is shorter than 32 characters; use a strong 256-bit secret in production.")

        owned_pool = None
        owned_writeback_pool = None
        owned_redis = None

        resolved_repo = repo
        if resolved_repo is None:
            owned_pool = create_pg_pool(cfg)
            resolved_repo = GoldV2Repository(PoolQueryable(owned_pool), gold_schema=cfg.gold_schema)

        resolved_cache = cache
        resolved_limiter = rate_limiter
        if resolved_cache is None or resolved_limiter is None:
            owned_redis = create_redis_client(cfg)

        redis_breaker = RedisCircuitBreaker(cfg.redis_circuit_breaker_sec)
        if resolved_cache is None:
            resolved_cache = RedisCacheManager(
                owned_redis,
                key_prefix=cfg.redis_key_prefix,
                default_ttl_sec=cfg.redis_default_ttl_sec,
                auth_snapshot_ttl_sec=cfg.redis_auth_snapshot_ttl_sec,
                negative_ttl_sec=cfg.redis_negative_ttl_sec,
                circuit_breaker=redis_breaker,
            )

        if resolved_limiter is None:
            resolved_limiter = RateLimiter(
                cfg.rate_limit_max,
                cfg.rate_limit_window_ms,
                redis_client=owned_redis,
                key_prefix=cfg.redis_key_prefix,
                circuit_breaker=redis_breaker,
            )

        resolved_abdm = abdm_client or AbdmHybridClient(cfg, resolved_cache)
        owned_writeback_pool = create_writeback_pg_pool(cfg)
        resolved_persister = AbdmLivePersister.from_config(cfg, owned_writeback_pool)

        fastapi_app.state.config = cfg
        fastapi_app.state.repo = resolved_repo
        fastapi_app.state.cache = resolved_cache
        fastapi_app.state.rate_limiter = resolved_limiter
        fastapi_app.state.service = PharmaRestService(
            resolved_repo,
            resolved_cache,
            config=cfg,
            abdm_client=resolved_abdm,
            abdm_persister=resolved_persister,
        )

        logger.info(
            "Started %s v%s (schema=%s, redis_enabled=%s, abdm_hybrid=%s, abdm_writeback=%s)",
            cfg.service_name,
            cfg.service_version,
            cfg.gold_schema,
            resolved_cache.enabled,
            resolved_abdm.enabled,
            bool(resolved_persister and resolved_persister.enabled),
        )
        try:
            yield
        finally:
            if owned_redis is not None:
                try:
                    owned_redis.close()
                except Exception:
                    pass
            if owned_writeback_pool is not None:
                try:
                    owned_writeback_pool.close()
                except Exception:
                    pass
            if owned_pool is not None:
                try:
                    owned_pool.close()
                except Exception:
                    pass

    fastapi_app = FastAPI(
        title="Pharma Gold v2 REST API",
        version=cfg.service_version,
        lifespan=lifespan,
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        generate_unique_id_function=_unique_operation_id,
    )
    fastapi_app.state.config = cfg
    if repo is not None and cache is not None:
        limiter = rate_limiter or RateLimiter(
            cfg.rate_limit_max,
            cfg.rate_limit_window_ms,
            key_prefix=cfg.redis_key_prefix,
        )
        resolved_abdm = abdm_client or AbdmHybridClient(cfg, cache)
        fastapi_app.state.repo = repo
        fastapi_app.state.cache = cache
        fastapi_app.state.rate_limiter = limiter
        fastapi_app.state.service = PharmaRestService(repo, cache, config=cfg, abdm_client=resolved_abdm)

    register_middleware_and_handlers(fastapi_app)
    for prefix in ("", "/v1"):
        for rtr in (
            health.router,
            medicines.router,
            clinical_drugs.router,
            discovery.router,
            clinical.router,
            terminology.router,
            hospital.router,
            audit.router,
        ):
            fastapi_app.include_router(rtr, prefix=prefix)
    return fastapi_app


app = create_app()


def main() -> None:
    cfg = load_config()
    uvicorn.run(
        "app.main:app",
        host=cfg.api_host,
        port=cfg.api_port,
        log_level="info",
        access_log=False,
    )


if __name__ == "__main__":
    main()
