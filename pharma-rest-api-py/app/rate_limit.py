"""Re-exports distributed Redis/in-memory RateLimiter from pharma_core."""

from pharma_core.rate_limit import RateLimiter

__all__ = ["RateLimiter"]
