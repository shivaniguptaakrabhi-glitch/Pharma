"""Thread-safe in-process operational metrics collector shared across Intelligence Core and REST/MCP."""

from __future__ import annotations

from collections import Counter, deque
import math
import threading


class CoreMetricsCollector:
    """Tracks request volume, cache hit/miss/degraded counts, zero-result rate, ABDM calls, and p50/p95 latency."""

    def __init__(
        self,
        *,
        max_samples: int = 2000,
        p95_alert_ms: float = 500.0,
        zero_result_alert_rate: float = 0.25,
        error_alert_rate: float = 0.05,
    ) -> None:
        self._lock = threading.Lock()
        self._latencies_ms: deque[float] = deque(maxlen=max_samples)
        self._counters: Counter[str] = Counter()
        self._by_operation: Counter[str] = Counter()
        self._p95_alert_ms = float(p95_alert_ms)
        self._zero_result_alert_rate = float(zero_result_alert_rate)
        self._error_alert_rate = float(error_alert_rate)

    def record_operation(
        self,
        *,
        operation: str,
        cache_status: str,
        duration_ms: float,
        outcome: str,
        zero_results: bool = False,
        abdm_live_called: bool = False,
    ) -> None:
        with self._lock:
            self._counters["requests_total"] += 1
            self._counters[f"outcome_{outcome}"] += 1
            self._counters[f"cache_{cache_status.lower()}"] += 1
            if zero_results:
                self._counters["zero_result_searches"] += 1
            if abdm_live_called:
                self._counters["abdm_live_calls"] += 1
            self._by_operation[operation] += 1
            self._latencies_ms.append(float(duration_ms))

    def record_auth_denial(self) -> None:
        with self._lock:
            self._counters["auth_denials"] += 1

    def snapshot(self) -> dict[str, object]:
        with self._lock:
            samples = sorted(self._latencies_ms)
            count = len(samples)
            p50 = samples[int(0.50 * (count - 1))] if count else 0.0
            p95 = samples[min(count - 1, int(math.ceil(0.95 * count) - 1))] if count else 0.0
            total = self._counters["requests_total"]
            zero_searches = self._counters["zero_result_searches"]
            errors = self._counters["outcome_error"]
            zero_rate = round(zero_searches / total, 4) if total else 0.0
            err_rate = round(errors / total, 4) if total else 0.0

            alerts: list[dict[str, object]] = []
            if count >= 10 and p95 > self._p95_alert_ms:
                alerts.append({"code": "high_p95_latency", "value": round(p95, 2), "threshold": self._p95_alert_ms})
            if total >= 10 and zero_rate > self._zero_result_alert_rate:
                alerts.append({"code": "high_zero_result_rate", "value": zero_rate, "threshold": self._zero_result_alert_rate})
            if total >= 10 and err_rate > self._error_alert_rate:
                alerts.append({"code": "high_error_rate", "value": err_rate, "threshold": self._error_alert_rate})

            return {
                "requests_total": total,
                "outcome_ok": self._counters["outcome_ok"],
                "outcome_error": errors,
                "error_rate": err_rate,
                "cache_hit": self._counters["cache_hit"],
                "cache_miss": self._counters["cache_miss"],
                "cache_bypass": self._counters["cache_bypass"],
                "cache_degraded": self._counters["cache_degraded"],
                "zero_result_searches": zero_searches,
                "zero_result_rate": zero_rate,
                "abdm_live_calls": self._counters["abdm_live_calls"],
                "auth_denials": self._counters["auth_denials"],
                "latency_ms": {
                    "samples": count,
                    "p50": round(p50, 2),
                    "p95": round(p95, 2),
                },
                "alerts": alerts,
                "by_operation": dict(self._by_operation),
            }
