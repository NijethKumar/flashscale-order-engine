import hashlib
import json
import random
import sqlite3
import threading
import time
import uuid
from contextlib import closing
from typing import Any, Dict, List, Optional, Tuple


class ProductNotFoundError(Exception):
    """Raised when a requested SKU does not exist."""


class InsufficientStockError(Exception):
    """Raised when available inventory cannot satisfy the requested quantity."""


class IdempotencyConflictError(Exception):
    """Raised when an idempotency key is reused with a different request payload."""


def hash_order_payload(sku: str, quantity: int, customer_id: str) -> str:
    """Compute a deterministic SHA-256 digest for idempotency payload validation."""
    canonical = json.dumps(
        {"sku": sku, "quantity": quantity, "customer_id": customer_id},
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class OrderRepository:
    """SQLite-backed repository implementing OCC, idempotency, and transactional outbox."""

    def __init__(self, db_path: str) -> None:
        self._db_path = db_path
        self._write_lock = threading.Lock()
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._db_path, timeout=15.0, isolation_level=None, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON;")
        return conn

    def _init_schema(self) -> None:
        with closing(self._connect()) as conn:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS products (
                    sku TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    price_cents INTEGER NOT NULL,
                    stock INTEGER NOT NULL CHECK (stock >= 0),
                    version INTEGER NOT NULL DEFAULT 1,
                    updated_at REAL NOT NULL
                );

                CREATE TABLE IF NOT EXISTS orders (
                    order_id TEXT PRIMARY KEY,
                    idempotency_key TEXT NOT NULL UNIQUE,
                    request_hash TEXT NOT NULL,
                    sku TEXT NOT NULL,
                    quantity INTEGER NOT NULL CHECK (quantity > 0),
                    customer_id TEXT NOT NULL,
                    total_cents INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    FOREIGN KEY (sku) REFERENCES products(sku)
                );

                CREATE TABLE IF NOT EXISTS outbox_events (
                    event_id TEXT PRIMARY KEY,
                    order_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    status TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    next_attempt_at REAL NOT NULL,
                    last_error TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    FOREIGN KEY (order_id) REFERENCES orders(order_id)
                );

                CREATE INDEX IF NOT EXISTS idx_outbox_pending
                    ON outbox_events(status, next_attempt_at);
                """
            )

    def upsert_product(self, sku: str, name: str, price_cents: int, stock: int) -> Dict[str, Any]:
        """Create or update a product SKU with initial inventory."""
        now = time.time()
        with self._write_lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                existing = conn.execute("SELECT sku FROM products WHERE sku = ?", (sku,)).fetchone()
                if existing:
                    conn.execute(
                        """
                        UPDATE products
                        SET name = ?, price_cents = ?, stock = ?, version = version + 1, updated_at = ?
                        WHERE sku = ?
                        """,
                        (name, price_cents, stock, now, sku),
                    )
                else:
                    conn.execute(
                        """
                        INSERT INTO products (sku, name, price_cents, stock, version, updated_at)
                        VALUES (?, ?, ?, ?, 1, ?)
                        """,
                        (sku, name, price_cents, stock, now),
                    )
                row = conn.execute("SELECT * FROM products WHERE sku = ?", (sku,)).fetchone()
                conn.execute("COMMIT;")
                return dict(row)
            except Exception:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise

    def get_product(self, sku: str) -> Optional[Dict[str, Any]]:
        """Fetch a single product by SKU."""
        with closing(self._connect()) as conn:
            row = conn.execute("SELECT * FROM products WHERE sku = ?", (sku,)).fetchone()
            return dict(row) if row else None

    def list_products(self) -> List[Dict[str, Any]]:
        """List all products ordered by SKU."""
        with closing(self._connect()) as conn:
            rows = conn.execute("SELECT * FROM products ORDER BY sku").fetchall()
            return [dict(r) for r in rows]

    def get_order(self, order_id: str) -> Optional[Dict[str, Any]]:
        """Fetch an order by ID."""
        with closing(self._connect()) as conn:
            row = conn.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone()
            return dict(row) if row else None

    def list_orders(self, limit: int = 50) -> List[Dict[str, Any]]:
        """List recent orders."""
        with closing(self._connect()) as conn:
            rows = conn.execute(
                "SELECT * FROM orders ORDER BY created_at DESC LIMIT ?", (limit,)
            ).fetchall()
            return [dict(r) for r in rows]

    def create_order_idempotent(
        self,
        idempotency_key: str,
        sku: str,
        quantity: int,
        customer_id: str,
        simulate_failure: bool = False,
        max_occ_attempts: int = 40,
    ) -> Tuple[Dict[str, Any], bool]:
        """
        Reserve stock via OCC and insert order + outbox event atomically.

        Returns `(order_dict, replayed)`.
        """
        req_hash = hash_order_payload(sku, quantity, customer_id)

        for attempt in range(max_occ_attempts):
            with closing(self._connect()) as conn:
                existing = conn.execute(
                    "SELECT * FROM orders WHERE idempotency_key = ?", (idempotency_key,)
                ).fetchone()
                if existing:
                    if existing["request_hash"] != req_hash:
                        raise IdempotencyConflictError(
                            "Idempotency-Key already used with a different request payload."
                        )
                    return dict(existing), True

                product = conn.execute("SELECT * FROM products WHERE sku = ?", (sku,)).fetchone()
                if not product:
                    raise ProductNotFoundError(f"Unknown SKU: {sku}")
                if product["stock"] < quantity:
                    raise InsufficientStockError(
                        f"Insufficient stock for {sku}: requested {quantity}, available {product['stock']}"
                    )
                observed_version = product["version"]
                unit_price = product["price_cents"]

            # Perform atomic reservation + order + outbox insert in one transaction.
            now = time.time()
            order_id = f"ord_{uuid.uuid4().hex[:12]}"
            event_id = f"evt_{uuid.uuid4().hex[:12]}"
            total_cents = unit_price * quantity
            payload = json.dumps(
                {
                    "order_id": order_id,
                    "sku": sku,
                    "quantity": quantity,
                    "customer_id": customer_id,
                    "total_cents": total_cents,
                    "simulate_failure": simulate_failure,
                }
            )

            with self._write_lock, closing(self._connect()) as conn:
                conn.execute("BEGIN IMMEDIATE;")
                try:
                    existing = conn.execute(
                        "SELECT * FROM orders WHERE idempotency_key = ?", (idempotency_key,)
                    ).fetchone()
                    if existing:
                        conn.execute("ROLLBACK;")
                        if existing["request_hash"] != req_hash:
                            raise IdempotencyConflictError(
                                "Idempotency-Key already used with a different request payload."
                            )
                        return dict(existing), True

                    updated = conn.execute(
                        """
                        UPDATE products
                        SET stock = stock - ?, version = version + 1, updated_at = ?
                        WHERE sku = ? AND version = ? AND stock >= ?
                        """,
                        (quantity, now, sku, observed_version, quantity),
                    )
                    if updated.rowcount == 0:
                        conn.execute("ROLLBACK;")
                        latest = conn.execute("SELECT stock FROM products WHERE sku = ?", (sku,)).fetchone()
                        if not latest:
                            raise ProductNotFoundError(f"Unknown SKU: {sku}")
                        if latest["stock"] < quantity:
                            raise InsufficientStockError(
                                f"Insufficient stock for {sku}: requested {quantity}, available {latest['stock']}"
                            )
                        # Version changed concurrently while stock remains sufficient; jittered OCC retry.
                        time.sleep(random.uniform(0.0005, 0.003) * min(attempt + 1, 8))
                        continue

                    conn.execute(
                        """
                        INSERT INTO orders (
                            order_id, idempotency_key, request_hash, sku, quantity,
                            customer_id, total_cents, status, created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, 'PENDING_FULFILLMENT', ?, ?)
                        """,
                        (order_id, idempotency_key, req_hash, sku, quantity, customer_id, total_cents, now, now),
                    )
                    conn.execute(
                        """
                        INSERT INTO outbox_events (
                            event_id, order_id, event_type, payload_json, status,
                            attempts, next_attempt_at, last_error, created_at, updated_at
                        ) VALUES (?, ?, 'ORDER_CREATED', ?, 'PENDING', 0, ?, NULL, ?, ?)
                        """,
                        (event_id, order_id, payload, now, now, now),
                    )
                    row = conn.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone()
                    conn.execute("COMMIT;")
                    return dict(row), False
                except Exception:
                    if conn.in_transaction:
                        conn.execute("ROLLBACK;")
                    raise

        raise InsufficientStockError(f"Concurrent contention prevented reservation for {sku}; please retry.")

    def fetch_due_outbox_events(self, now: float, limit: int = 10) -> List[Dict[str, Any]]:
        """Fetch outbox events ready for delivery."""
        with closing(self._connect()) as conn:
            rows = conn.execute(
                """
                SELECT * FROM outbox_events
                WHERE status IN ('PENDING', 'RETRY') AND next_attempt_at <= ?
                ORDER BY created_at ASC
                LIMIT ?
                """,
                (now, limit),
            ).fetchall()
            return [dict(r) for r in rows]

    def mark_outbox_completed(self, event_id: str, order_id: str) -> None:
        """Mark an outbox event processed and confirm the parent order."""
        now = time.time()
        with self._write_lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    "UPDATE outbox_events SET status = 'PROCESSED', updated_at = ? WHERE event_id = ?",
                    (now, event_id),
                )
                conn.execute(
                    "UPDATE orders SET status = 'CONFIRMED', updated_at = ? WHERE order_id = ?",
                    (now, order_id),
                )
                conn.execute("COMMIT;")
            except Exception:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise

    def mark_outbox_retry_or_dlq(
        self,
        event_id: str,
        order_id: str,
        attempts: int,
        max_retries: int,
        next_attempt_at: float,
        error_msg: str,
    ) -> str:
        """Transition a failed outbox event to RETRY or DEAD_LETTER."""
        now = time.time()
        moved_to_dlq = attempts >= max_retries
        new_event_status = "DEAD_LETTER" if moved_to_dlq else "RETRY"
        new_order_status = "FAILED_DLQ" if moved_to_dlq else "PENDING_FULFILLMENT"

        with self._write_lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    """
                    UPDATE outbox_events
                    SET status = ?, attempts = ?, next_attempt_at = ?, last_error = ?, updated_at = ?
                    WHERE event_id = ?
                    """,
                    (new_event_status, attempts, next_attempt_at, error_msg[:500], now, event_id),
                )
                conn.execute(
                    "UPDATE orders SET status = ?, updated_at = ? WHERE order_id = ?",
                    (new_order_status, now, order_id),
                )
                conn.execute("COMMIT;")
                return new_event_status
            except Exception:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise

    def list_dlq_events(self) -> List[Dict[str, Any]]:
        """List all events currently in DEAD_LETTER status."""
        with closing(self._connect()) as conn:
            rows = conn.execute(
                "SELECT * FROM outbox_events WHERE status = 'DEAD_LETTER' ORDER BY updated_at DESC"
            ).fetchall()
            return [dict(r) for r in rows]

    def replay_dlq_event(self, event_id: str) -> Optional[Dict[str, Any]]:
        """Reset a DEAD_LETTER event back to PENDING and clear simulate_failure."""
        now = time.time()
        with self._write_lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                row = conn.execute(
                    "SELECT * FROM outbox_events WHERE event_id = ? AND status = 'DEAD_LETTER'",
                    (event_id,),
                ).fetchone()
                if not row:
                    conn.execute("ROLLBACK;")
                    return None

                payload = json.loads(row["payload_json"])
                payload["simulate_failure"] = False

                conn.execute(
                    """
                    UPDATE outbox_events
                    SET status = 'PENDING', attempts = 0, next_attempt_at = ?, last_error = NULL,
                        payload_json = ?, updated_at = ?
                    WHERE event_id = ?
                    """,
                    (now, json.dumps(payload), now, event_id),
                )
                conn.execute(
                    "UPDATE orders SET status = 'PENDING_FULFILLMENT', updated_at = ? WHERE order_id = ?",
                    (now, row["order_id"]),
                )
                updated = conn.execute("SELECT * FROM outbox_events WHERE event_id = ?", (event_id,)).fetchone()
                conn.execute("COMMIT;")
                return dict(updated)
            except Exception:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise
