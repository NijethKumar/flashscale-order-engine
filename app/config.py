import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    """Runtime configuration loaded from environment variables."""

    port: int = int(os.getenv("PORT", "8080"))
    db_path: str = os.getenv("DB_PATH", "flashscale.db")
    rate_limit_capacity: int = int(os.getenv("RATE_LIMIT_CAPACITY", "30"))
    rate_limit_refill_per_sec: float = float(os.getenv("RATE_LIMIT_REFILL_PER_SEC", "10.0"))
    outbox_poll_interval_sec: float = float(os.getenv("OUTBOX_POLL_INTERVAL_SEC", "0.2"))
    outbox_max_retries: int = int(os.getenv("OUTBOX_MAX_RETRIES", "3"))
    outbox_base_backoff_sec: float = float(os.getenv("OUTBOX_BASE_BACKOFF_SEC", "0.1"))
    cb_failure_threshold: int = int(os.getenv("CB_FAILURE_THRESHOLD", "3"))
    cb_recovery_timeout_sec: float = float(os.getenv("CB_RECOVERY_TIMEOUT_SEC", "2.0"))
