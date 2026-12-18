import time
from typing import Any, Callable, Dict, Optional

from flask import Flask, Response, g, jsonify, request

from app.circuit_breaker import CircuitBreaker
from app.config import Settings
from app.metrics import MetricsRegistry
from app.rate_limiter import TokenBucketRateLimiter
from app.storage import (
    IdempotencyConflictError,
    InsufficientStockError,
    OrderRepository,
    ProductNotFoundError,
)
from app.worker import OutboxWorker


DASHBOARD_HTML = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <title>FlashScale Order &amp; Inventory Engine</title>
  <style>
    body { font-family: system-ui, -apple-system, sans-serif; margin: 24px auto; max-width: 980px; color: #111827; background: #f8fafc; padding: 0 16px; }
    h1 { margin-bottom: 4px; }
    .sub { color: #4b5563; margin-top: 0; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 12px; margin: 18px 0; }
    .card { background: #fff; border: 1px solid #e5e7eb; border-radius: 10px; padding: 14px; }
    .label { font-size: 12px; color: #6b7280; text-transform: uppercase; letter-spacing: .04em; }
    .val { font-size: 22px; font-weight: 700; margin-top: 4px; }
    pre { background: #0f172a; color: #e2e8f0; padding: 12px; border-radius: 8px; overflow-x: auto; font-size: 13px; }
    button { background: #2563eb; color: #fff; border: 0; padding: 8px 14px; border-radius: 6px; cursor: pointer; font-weight: 600; }
    button:hover { background: #1d4ed8; }
    .row { display: flex; gap: 10px; flex-wrap: wrap; align-items: center; margin: 12px 0; }
    input { padding: 7px 10px; border: 1px solid #cbd5e1; border-radius: 6px; }
  </style>
</head>
<body>
  <h1>FlashScale Order &amp; Inventory Engine</h1>
  <p class="sub">Optimistic Concurrency Control &bull; Idempotency Keys &bull; Token Bucket Rate Limiter &bull; Transactional Outbox + DLQ</p>

  <div class="row">
    <input id="sku" value="ECHO-DOT-5" placeholder="SKU" />
    <input id="qty" type="number" value="1" min="1" style="width:80px" />
    <input id="cust" value="cust-101" placeholder="Customer ID" />
    <button onclick="placeOrder()">Place Idempotent Order</button>
    <button onclick="refresh()" style="background:#475569">Refresh</button>
  </div>

  <div class="grid" id="stats"></div>

  <div class="card">
    <div class="label">Products &amp; Recent Orders / DLQ</div>
    <pre id="dump">Loading...</pre>
  </div>

  <script>
    async function placeOrder() {
      const key = "ui-" + Date.now() + "-" + Math.random().toString(36).slice(2, 7);
      const res = await fetch("/api/orders", {
        method: "POST",
        headers: { "Content-Type": "application/json", "Idempotency-Key": key },
        body: JSON.stringify({
          sku: document.getElementById("sku").value,
          quantity: Number(document.getElementById("qty").value),
          customer_id: document.getElementById("cust").value
        })
      });
      const data = await res.json();
      alert("HTTP " + res.status + "\\n" + JSON.stringify(data, null, 2));
      refresh();
    }

    async function refresh() {
      const [h, m, p, o, d] = await Promise.all([
        fetch("/health").then(r => r.json()),
        fetch("/metrics").then(r => r.json()),
        fetch("/api/products").then(r => r.json()),
        fetch("/api/orders").then(r => r.json()),
        fetch("/api/dlq").then(r => r.json()),
      ]);
      const c = m.counters;
      document.getElementById("stats").innerHTML = [
        ["Circuit State", h.circuit_state],
        ["Orders Created", c.orders_created_total],
        ["Idempotent Replays", c.idempotent_replays_total],
        ["p95 Latency (ms)", m.latency_ms.p95]
      ].map(([k, v]) => `<div class="card"><div class="label">${k}</div><div class="val">${v}</div></div>`).join("");
      document.getElementById("dump").textContent = JSON.stringify({ products: p.products, orders: o.orders, dlq: d.events }, null, 2);
    }
    refresh();
  </script>
</body>
</html>
"""


def create_app(
    settings: Optional[Settings] = None,
    fulfillment_handler: Optional[Callable[[Dict[str, object]], None]] = None,
    start_worker: bool = True,
) -> Flask:
    """Create and configure the FlashScale Flask application."""
    cfg = settings or Settings()
    app = Flask(__name__)

    repo = OrderRepository(cfg.db_path)
    metrics = MetricsRegistry()
    limiter = TokenBucketRateLimiter(cfg.rate_limit_capacity, cfg.rate_limit_refill_per_sec)
    breaker = CircuitBreaker(cfg.cb_failure_threshold, cfg.cb_recovery_timeout_sec)
    worker = OutboxWorker(
        repo=repo,
        metrics=metrics,
        circuit_breaker=breaker,
        poll_interval_sec=cfg.outbox_poll_interval_sec,
        max_retries=cfg.outbox_max_retries,
        base_backoff_sec=cfg.outbox_base_backoff_sec,
        handler=fulfillment_handler,
    )

    app.extensions["repo"] = repo
    app.extensions["metrics"] = metrics
    app.extensions["limiter"] = limiter
    app.extensions["breaker"] = breaker
    app.extensions["worker"] = worker

    if start_worker:
        worker.start()

    @app.before_request
    def _track_start() -> None:
        g.start_time = time.perf_counter()
        metrics.inc("requests_total")

    @app.after_request
    def _track_end(response: Response) -> Response:
        started = getattr(g, "start_time", None)
        if started is not None:
            metrics.observe_latency((time.perf_counter() - started) * 1000.0)
        return response

    @app.get("/")
    def index() -> Response:
        return Response(DASHBOARD_HTML, mimetype="text/html")

    @app.get("/health")
    def health() -> Any:
        return jsonify({"status": "ok", "circuit_state": breaker.state.value}), 200

    @app.get("/metrics")
    def get_metrics() -> Any:
        return jsonify(metrics.snapshot()), 200

    @app.post("/api/products")
    def create_or_update_product() -> Any:
        body = request.get_json(silent=True) or {}
        sku = str(body.get("sku", "")).strip()
        name = str(body.get("name", "")).strip()
        price_cents = body.get("price_cents")
        stock = body.get("stock")
        if not sku or not name or not isinstance(price_cents, int) or not isinstance(stock, int):
            return jsonify({"error": "sku, name, integer price_cents, and integer stock are required"}), 400
        if price_cents < 0 or stock < 0:
            return jsonify({"error": "price_cents and stock must be non-negative"}), 400
        product = repo.upsert_product(sku=sku, name=name, price_cents=price_cents, stock=stock)
        return jsonify(product), 201

    @app.get("/api/products")
    def list_products() -> Any:
        return jsonify({"products": repo.list_products()}), 200

    @app.get("/api/products/<sku>")
    def get_product(sku: str) -> Any:
        product = repo.get_product(sku)
        if not product:
            return jsonify({"error": f"Unknown SKU: {sku}"}), 404
        return jsonify(product), 200

    @app.post("/api/orders")
    def create_order() -> Any:
        client_key = request.headers.get("X-Client-Id") or request.remote_addr or "anonymous"
        rl = limiter.allow(client_key)
        if not rl.allowed:
            metrics.inc("rate_limited_total")
            resp = jsonify({"error": "Rate limit exceeded", "retry_after_sec": rl.retry_after_sec})
            resp.status_code = 429
            resp.headers["Retry-After"] = str(rl.retry_after_sec)
            return resp

        idem_key = request.headers.get("Idempotency-Key", "").strip()
        if not idem_key:
            return jsonify({"error": "Idempotency-Key header is required"}), 400

        body = request.get_json(silent=True) or {}
        sku = str(body.get("sku", "")).strip()
        customer_id = str(body.get("customer_id", "")).strip()
        quantity = body.get("quantity")
        simulate_failure = bool(body.get("simulate_failure", False))

        if not sku or not customer_id or not isinstance(quantity, int) or quantity <= 0:
            return jsonify({"error": "sku, customer_id, and positive integer quantity are required"}), 400

        try:
            order, replayed = repo.create_order_idempotent(
                idempotency_key=idem_key,
                sku=sku,
                quantity=quantity,
                customer_id=customer_id,
                simulate_failure=simulate_failure,
            )
        except ProductNotFoundError as exc:
            return jsonify({"error": str(exc)}), 404
        except IdempotencyConflictError as exc:
            return jsonify({"error": str(exc)}), 409
        except InsufficientStockError as exc:
            metrics.inc("stock_conflicts_total")
            return jsonify({"error": str(exc)}), 409

        if replayed:
            metrics.inc("idempotent_replays_total")
        else:
            metrics.inc("orders_created_total")

        resp = jsonify({"order": order, "idempotent_replay": replayed})
        resp.status_code = 200 if replayed else 201
        resp.headers["X-RateLimit-Remaining"] = str(rl.remaining)
        return resp

    @app.get("/api/orders")
    def list_orders() -> Any:
        return jsonify({"orders": repo.list_orders()}), 200

    @app.get("/api/orders/<order_id>")
    def get_order(order_id: str) -> Any:
        order = repo.get_order(order_id)
        if not order:
            return jsonify({"error": f"Unknown order: {order_id}"}), 404
        return jsonify(order), 200

    @app.get("/api/dlq")
    def list_dlq() -> Any:
        return jsonify({"events": repo.list_dlq_events()}), 200

    @app.post("/api/dlq/<event_id>/replay")
    def replay_dlq(event_id: str) -> Any:
        event = repo.replay_dlq_event(event_id)
        if not event:
            return jsonify({"error": f"DEAD_LETTER event not found: {event_id}"}), 404
        return jsonify({"replayed_event": event}), 200

    return app


if __name__ == "__main__":
    cfg = Settings()
    flask_app = create_app(cfg, start_worker=True)
    repo: OrderRepository = flask_app.extensions["repo"]
    if not repo.list_products():
        repo.upsert_product("ECHO-DOT-5", "Echo Dot (5th Gen)", 4999, 100)
    try:
        flask_app.run(host="0.0.0.0", port=cfg.port, threaded=True)
    finally:
        flask_app.extensions["worker"].stop()
