import json
import random
import threading
import time
from typing import Callable, Dict, Optional

from app.circuit_breaker import CircuitBreaker, CircuitBreakerOpenError
from app.metrics import MetricsRegistry
from app.storage import OrderRepository


def default_fulfillment_handler(payload: Dict[str, object]) -> None:
    """Simulated downstream payment & fulfillment call."""
    if payload.get("simulate_failure"):
        raise RuntimeError("Downstream payment gateway returned 503 Service Unavailable")


class OutboxWorker:
    """Polls transactional outbox events and delivers them with retry + DLQ + circuit breaker."""

    def __init__(
        self,
        repo: OrderRepository,
        metrics: MetricsRegistry,
        circuit_breaker: CircuitBreaker,
        poll_interval_sec: float = 0.2,
        max_retries: int = 3,
        base_backoff_sec: float = 0.1,
        handler: Optional[Callable[[Dict[str, object]], None]] = None,
    ) -> None:
        self._repo = repo
        self._metrics = metrics
        self._cb = circuit_breaker
        self._poll_interval = poll_interval_sec
        self._max_retries = max_retries
        self._base_backoff = base_backoff_sec
        self._handler = handler or default_fulfillment_handler
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        """Start the background outbox worker thread."""
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._run_loop, name="outbox-worker", daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 2.0) -> None:
        """Stop the background worker gracefully."""
        self._stop_event.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=timeout)

    def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            self.process_once()
            self._stop_event.wait(self._poll_interval)

    def process_once(self) -> int:
        """Process one batch of due outbox events; returns number attempted."""
        now = time.time()
        events = self._repo.fetch_due_outbox_events(now=now, limit=10)
        for evt in events:
            payload = json.loads(evt["payload_json"])
            try:
                self._cb.before_call()
                self._handler(payload)
                self._cb.record_success()
                self._repo.mark_outbox_completed(evt["event_id"], evt["order_id"])
                self._metrics.inc("outbox_processed_total")
            except CircuitBreakerOpenError as exc:
                next_at = time.time() + self._base_backoff
                self._repo.mark_outbox_retry_or_dlq(
                    event_id=evt["event_id"],
                    order_id=evt["order_id"],
                    attempts=evt["attempts"],
                    max_retries=self._max_retries,
                    next_attempt_at=next_at,
                    error_msg=str(exc),
                )
            except Exception as exc:
                self._cb.record_failure()
                attempts = evt["attempts"] + 1
                backoff = self._base_backoff * (2 ** (attempts - 1))
                jitter = random.uniform(0.0, self._base_backoff * 0.25)
                next_at = time.time() + backoff + jitter
                status = self._repo.mark_outbox_retry_or_dlq(
                    event_id=evt["event_id"],
                    order_id=evt["order_id"],
                    attempts=attempts,
                    max_retries=self._max_retries,
                    next_attempt_at=next_at,
                    error_msg=str(exc),
                )
                if status == "DEAD_LETTER":
                    self._metrics.inc("dlq_events_total")
                else:
                    self._metrics.inc("outbox_retried_total")
        return len(events)
