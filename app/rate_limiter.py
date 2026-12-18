import threading
import time
from dataclasses import dataclass
from typing import Callable, Dict


@dataclass(frozen=True)
class RateLimitResult:
    """Decision returned by the token bucket rate limiter."""

    allowed: bool
    remaining: int
    retry_after_sec: float


class TokenBucketRateLimiter:
    """Thread-safe per-key token bucket rate limiter."""

    def __init__(
        self,
        capacity: int,
        refill_rate_per_sec: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        if refill_rate_per_sec <= 0:
            raise ValueError("refill_rate_per_sec must be positive")
        self._capacity = float(capacity)
        self._refill_rate = float(refill_rate_per_sec)
        self._clock = clock
        self._lock = threading.Lock()
        self._buckets: Dict[str, tuple] = {}

    def allow(self, key: str, tokens: int = 1) -> RateLimitResult:
        """Attempt to consume `tokens` for `key`, returning allowance metadata."""
        if tokens <= 0:
            raise ValueError("tokens must be positive")

        now = self._clock()
        with self._lock:
            current_tokens, last_refill = self._buckets.get(key, (self._capacity, now))
            elapsed = max(0.0, now - last_refill)
            refilled = min(self._capacity, current_tokens + elapsed * self._refill_rate)

            if refilled >= tokens:
                remaining = refilled - tokens
                self._buckets[key] = (remaining, now)
                return RateLimitResult(allowed=True, remaining=int(remaining), retry_after_sec=0.0)

            self._buckets[key] = (refilled, now)
            deficit = tokens - refilled
            retry_after = deficit / self._refill_rate
            return RateLimitResult(allowed=False, remaining=0, retry_after_sec=round(retry_after, 3))
