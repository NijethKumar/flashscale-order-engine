import math
import threading
from collections import deque
from typing import Deque, Dict


class MetricsRegistry:
    """Thread-safe in-memory counters and bounded latency percentile tracker."""

    def __init__(self, max_samples: int = 2000) -> None:
        self._lock = threading.Lock()
        self._counters: Dict[str, int] = {
            "requests_total": 0,
            "orders_created_total": 0,
            "idempotent_replays_total": 0,
            "stock_conflicts_total": 0,
            "rate_limited_total": 0,
            "outbox_processed_total": 0,
            "outbox_retried_total": 0,
            "dlq_events_total": 0,
        }
        self._latencies_ms: Deque[float] = deque(maxlen=max_samples)

    def inc(self, name: str, delta: int = 1) -> None:
        """Increment a named counter."""
        with self._lock:
            self._counters[name] = self._counters.get(name, 0) + delta

    def observe_latency(self, duration_ms: float) -> None:
        """Record a request latency sample in milliseconds."""
        with self._lock:
            self._latencies_ms.append(round(duration_ms, 3))

    def snapshot(self) -> Dict[str, object]:
        """Return counters and p50/p95/p99 latency summary."""
        with self._lock:
            samples = sorted(self._latencies_ms)
            counters = dict(self._counters)

        return {
            "counters": counters,
            "latency_ms": {
                "count": len(samples),
                "p50": _percentile(samples, 0.50),
                "p95": _percentile(samples, 0.95),
                "p99": _percentile(samples, 0.99),
            },
        }


def _percentile(sorted_values: list, q: float) -> float:
    if not sorted_values:
        return 0.0
    idx = min(len(sorted_values) - 1, max(0, int(math.ceil(q * len(sorted_values))) - 1))
    return sorted_values[idx]
