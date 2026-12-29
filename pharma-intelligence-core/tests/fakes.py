"""In-memory FakeRedis for isolated core engine tests."""

from __future__ import annotations

import time
from typing import Any

from redis.exceptions import ConnectionError as RedisConnectionError

TENANT_A = "11111111-1111-1111-1111-111111111111"
TENANT_B = "22222222-2222-2222-2222-222222222222"
USER_A = "alice@hospital-a.org"
USER_B = "bob@hospital-b.org"


class FakeRedis:
    """Minimal TTL-aware Redis double supporting strings, MGET, INCR, SET NX, and Lua scripts."""

    def __init__(self, *, fail_mode: bool = False) -> None:
        self.fail_mode = fail_mode
        self._store: dict[str, tuple[str, float | None]] = {}

    def _check(self) -> None:
        if self.fail_mode:
            raise RedisConnectionError("Simulated Redis outage")

    def _purge(self, key: str) -> None:
        item = self._store.get(key)
        if item is not None and item[1] is not None and time.monotonic() >= item[1]:
            del self._store[key]

    def ping(self) -> bool:
        self._check()
        return True

    def get(self, key: str) -> str | None:
        self._check()
        self._purge(key)
        item = self._store.get(key)
        return item[0] if item is not None else None

    def set(self, key: str, value: Any, *, nx: bool = False, ex: int | None = None) -> bool:
        self._check()
        self._purge(key)
        if nx and key in self._store:
            return False
        exp = (time.monotonic() + ex) if ex is not None else None
        self._store[key] = (str(value), exp)
        return True

    def setex(self, key: str, ttl_sec: int, value: str) -> bool:
        return self.set(key, value, ex=ttl_sec)

    def mget(self, *keys: str) -> list[str | None]:
        self._check()
        return [self.get(k) for k in keys]

    def incr(self, key: str) -> int:
        self._check()
        self._purge(key)
        cur = int(self._store[key][0]) if key in self._store else 0
        exp = self._store[key][1] if key in self._store else None
        nxt = cur + 1
        self._store[key] = (str(nxt), exp)
        return nxt

    def eval(self, script: str, numkeys: int, *args: Any) -> Any:
        self._check()
        key = str(args[0])
        if "PEXPIRE" in script:
            window_ms = int(args[1])
            self._purge(key)
            now = time.monotonic()
            if key not in self._store:
                self._store[key] = ("1", now + (window_ms / 1000.0))
                return [1, window_ms]
            nxt = int(self._store[key][0]) + 1
            exp = self._store[key][1] or (now + (window_ms / 1000.0))
            self._store[key] = (str(nxt), exp)
            return [nxt, max(1, int((exp - now) * 1000))]
        if "redis.call('DEL'" in script:
            if self.get(key) == str(args[1]):
                del self._store[key]
                return 1
            return 0
        raise NotImplementedError("Unsupported Lua script")
