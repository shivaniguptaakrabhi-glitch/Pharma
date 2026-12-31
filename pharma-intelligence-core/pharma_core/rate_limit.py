"""Redis-backed fixed-window per-tenant/principal rate limiter with thread-safe in-memory fallback."""

from __future__ import annotations

import logging
import math
import threading
import time
from typing import Any, Callable

from redis.exceptions import RedisError

from pharma_core.cache import RedisCircuitBreaker, get_shared_redis_circuit_breaker
from pharma_core.errors import RateLimitExceededError

logger = logging.getLogger(__name__)

_LUA_FIXED_WINDOW = """
local current = redis.call('INCR', KEYS[1])
if current == 1 then
    redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[1]))
    return {current, tonumber(ARGV[1])}
end
local pttl = redis.call('PTTL', KEYS[1])
if pttl < 0 then
    redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[1]))
    pttl = tonumber(ARGV[1])
end
return {current, pttl}
"""


class RateLimiter:
    """Distributed Redis fixed-window limiter that degrades safely to local memory if Redis fails."""

    def __init__(
        self,
        max_requests: int,
        window_ms: int,
        *,
        redis_client: Any = None,
        key_prefix: str = "pharma:v2",
        now_ms_fn: Callable[[], int] | None = None,
        circuit_breaker: RedisCircuitBreaker | None = None,
    ) -> None:
        self.max_requests = max_requests
        self.window_ms = window_ms
        self._redis = redis_client
        self._key_prefix = key_prefix.rstrip(":")
        self._now_ms = now_ms_fn or (lambda: int(time.monotonic() * 1000))
        self._lock = threading.Lock()
        self._buckets: dict[str, tuple[int, int]] = {}
        self._ops = 0
        self._breaker = circuit_breaker or get_shared_redis_circuit_breaker(redis_client)

    def _consume_memory(self, key: str) -> tuple[bool, int, int]:
        now = self._now_ms()
        with self._lock:
            self._ops += 1
            if self._ops % 500 == 0 or len(self._buckets) > 10000:
                expired = [k for k, (_, reset_at) in self._buckets.items() if now >= reset_at]
                for k in expired:
                    del self._buckets[k]

            entry = self._buckets.get(key)
            if entry is None or now >= entry[1]:
                self._buckets[key] = (1, now + self.window_ms)
                return True, max(0, self.max_requests - 1), self.window_ms

            count, reset_at = entry
            if count >= self.max_requests:
                return False, 0, max(1, reset_at - now)

            new_count = count + 1
            self._buckets[key] = (new_count, reset_at)
            return True, max(0, self.max_requests - new_count), max(1, reset_at - now)

    def consume(self, key: str) -> tuple[bool, int, int]:
        """Consume 1 request. Returns (allowed, remaining, retry_or_reset_ms)."""
        if self.max_requests <= 0:
            return True, 0, 0

        if self._redis is not None:
            attempt_epoch = self._breaker.acquire_attempt()
            if attempt_epoch is not None:
                redis_key = f"{self._key_prefix}:rl:{key}"
                try:
                    res = self._redis.eval(_LUA_FIXED_WINDOW, 1, redis_key, self.window_ms)
                    self._breaker.record_success()
                    count = int(res[0])
                    pttl = max(1, int(res[1]))
                    if count > self.max_requests:
                        return False, 0, pttl
                    return True, max(0, self.max_requests - count), pttl
                except (RedisError, OSError) as exc:
                    if self._breaker.record_failure(expected_epoch=attempt_epoch):
                        logger.warning(
                            "Redis rate limiter degraded to process-local memory (opening %.1fs circuit breaker): %s",
                            self._breaker.cooldown_sec,
                            exc,
                        )
                except (ValueError, TypeError) as exc:
                    logger.warning("Unexpected Redis rate limiter payload (degrading locally): %s", exc)

        return self._consume_memory(key)

    def check_or_raise(self, key: str) -> dict[str, str]:
        """Check rate limit and return standard X-RateLimit headers or raise 429."""
        if self.max_requests <= 0:
            return {}
        allowed, remaining, reset_ms = self.consume(key)
        headers = {
            "X-RateLimit-Limit": str(self.max_requests),
            "X-RateLimit-Remaining": str(remaining),
            "X-RateLimit-Reset": str(max(1, math.ceil(reset_ms / 1000))),
        }
        if not allowed:
            raise RateLimitExceededError(retry_after_sec=max(1, math.ceil(reset_ms / 1000)))
        return headers
