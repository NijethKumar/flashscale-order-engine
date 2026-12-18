"""Concurrent flash-sale benchmark for FlashScale Order & Inventory Engine."""

import math
import os
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from app.config import Settings
from app.server import create_app


def percentile(values: list, q: float) -> float:
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(math.ceil(q * len(ordered))) - 1))
    return round(ordered[idx], 2)


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp_dir:
        settings = Settings(
            db_path=os.path.join(tmp_dir, "bench.db"),
            rate_limit_capacity=5000,
            rate_limit_refill_per_sec=5000.0,
            outbox_poll_interval_sec=0.05,
        )
        app = create_app(settings, start_worker=True)
        client = app.test_client()
        client.post(
            "/api/products",
            json={"sku": "PRIME-DEAL-1", "name": "Flash Deal SKU", "price_cents": 2999, "stock": 50},
        )

        total_requests = 120
        workers = 24
        barrier = threading.Barrier(workers)
        latencies_ms = []
        statuses = []
        lock = threading.Lock()

        def run_one(i: int) -> None:
            c = app.test_client()
            if i < workers:
                barrier.wait()
            t0 = time.perf_counter()
            res = c.post(
                "/api/orders",
                headers={"Idempotency-Key": f"bench-{i}", "X-Client-Id": f"u-{i}"},
                json={"sku": "PRIME-DEAL-1", "quantity": 1, "customer_id": f"cust-{i}"},
            )
            dt = (time.perf_counter() - t0) * 1000.0
            with lock:
                latencies_ms.append(dt)
                statuses.append(res.status_code)

        t_start = time.perf_counter()
        with ThreadPoolExecutor(max_workers=workers) as pool:
            list(pool.map(run_one, range(total_requests)))
        total_sec = time.perf_counter() - t_start

        product = client.get("/api/products/PRIME-DEAL-1").get_json()
        app.extensions["worker"].stop()

        print("=== FlashScale Flash-Sale Benchmark ===")
        print(f"Total requests   : {total_requests} (concurrency={workers})")
        print(f"Succeeded (201)  : {statuses.count(201)}")
        print(f"Rejected (409)   : {statuses.count(409)}")
        print(f"Remaining stock  : {product['stock']}")
        print(f"Throughput       : {round(total_requests / total_sec, 1)} req/s")
        print(f"Latency p50/p95  : {percentile(latencies_ms, 0.50)} ms / {percentile(latencies_ms, 0.95)} ms")
        print(f"Latency p99      : {percentile(latencies_ms, 0.99)} ms")


if __name__ == "__main__":
    main()
