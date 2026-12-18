import os
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

from app.config import Settings
from app.server import create_app


class OrderEngineTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp_dir.name, "test.db")
        self.settings = Settings(
            db_path=self.db_path,
            rate_limit_capacity=100,
            rate_limit_refill_per_sec=100.0,
            outbox_poll_interval_sec=0.05,
            outbox_max_retries=2,
            outbox_base_backoff_sec=0.02,
            cb_failure_threshold=5,
            cb_recovery_timeout_sec=0.2,
        )
        self.app = create_app(self.settings, start_worker=False)
        self.client = self.app.test_client()
        self.worker = self.app.extensions["worker"]

        resp = self.client.post(
            "/api/products",
            json={"sku": "KINDLE-11", "name": "Kindle 11th Gen", "price_cents": 9999, "stock": 10},
        )
        self.assertEqual(resp.status_code, 201)

    def tearDown(self) -> None:
        self.worker.stop()
        self.tmp_dir.cleanup()

    def test_idempotent_order_replay_and_conflict(self) -> None:
        headers = {"Idempotency-Key": "idem-abc-1"}
        payload = {"sku": "KINDLE-11", "quantity": 2, "customer_id": "cust-1"}

        first = self.client.post("/api/orders", headers=headers, json=payload)
        self.assertEqual(first.status_code, 201)
        first_data = first.get_json()
        self.assertFalse(first_data["idempotent_replay"])

        # Replay with identical payload returns existing order without deducting stock twice
        second = self.client.post("/api/orders", headers=headers, json=payload)
        self.assertEqual(second.status_code, 200)
        second_data = second.get_json()
        self.assertTrue(second_data["idempotent_replay"])
        self.assertEqual(second_data["order"]["order_id"], first_data["order"]["order_id"])

        product = self.client.get("/api/products/KINDLE-11").get_json()
        self.assertEqual(product["stock"], 8)

        # Reusing the same key with a different payload must be rejected
        conflict = self.client.post(
            "/api/orders",
            headers=headers,
            json={"sku": "KINDLE-11", "quantity": 3, "customer_id": "cust-1"},
        )
        self.assertEqual(conflict.status_code, 409)

    def test_concurrent_flash_sale_prevents_oversell(self) -> None:
        # 30 concurrent buyers racing for 10 units -> strictly 10 succeed, 20 rejected
        total_buyers = 30
        barrier = threading.Barrier(total_buyers)

        def buy(idx: int) -> int:
            c = self.app.test_client()
            barrier.wait()
            res = c.post(
                "/api/orders",
                headers={"Idempotency-Key": f"flash-{idx}", "X-Client-Id": f"buyer-{idx}"},
                json={"sku": "KINDLE-11", "quantity": 1, "customer_id": f"cust-{idx}"},
            )
            return res.status_code

        with ThreadPoolExecutor(max_workers=total_buyers) as pool:
            statuses = list(pool.map(buy, range(total_buyers)))

        self.assertEqual(statuses.count(201), 10)
        self.assertEqual(statuses.count(409), 20)

        product = self.client.get("/api/products/KINDLE-11").get_json()
        self.assertEqual(product["stock"], 0)

    def test_outbox_dlq_and_replay_recovery(self) -> None:
        self.worker.start()

        res = self.client.post(
            "/api/orders",
            headers={"Idempotency-Key": "dlq-order-1"},
            json={
                "sku": "KINDLE-11",
                "quantity": 1,
                "customer_id": "cust-dlq",
                "simulate_failure": True,
            },
        )
        self.assertEqual(res.status_code, 201)
        order_id = res.get_json()["order"]["order_id"]

        # Wait for worker retries to exhaust and move event into DEAD_LETTER
        dlq_events = []
        deadline = time.time() + 3.0
        while time.time() < deadline:
            dlq_events = self.client.get("/api/dlq").get_json()["events"]
            if dlq_events:
                break
            time.sleep(0.05)

        self.assertEqual(len(dlq_events), 1)
        event_id = dlq_events[0]["event_id"]

        order = self.client.get(f"/api/orders/{order_id}").get_json()
        self.assertEqual(order["status"], "FAILED_DLQ")

        # Replay event from DLQ and verify order transitions to CONFIRMED
        replay_res = self.client.post(f"/api/dlq/{event_id}/replay")
        self.assertEqual(replay_res.status_code, 200)

        deadline = time.time() + 3.0
        while time.time() < deadline:
            order = self.client.get(f"/api/orders/{order_id}").get_json()
            if order["status"] == "CONFIRMED":
                break
            time.sleep(0.05)

        self.assertEqual(order["status"], "CONFIRMED")

    def test_rate_limiting_enforced(self) -> None:
        tight_settings = Settings(
            db_path=os.path.join(self.tmp_dir.name, "tight.db"),
            rate_limit_capacity=2,
            rate_limit_refill_per_sec=0.1,
        )
        tight_app = create_app(tight_settings, start_worker=False)
        client = tight_app.test_client()
        client.post("/api/products", json={"sku": "SKU-1", "name": "Item", "price_cents": 100, "stock": 10})

        r1 = client.post(
            "/api/orders",
            headers={"Idempotency-Key": "k1", "X-Client-Id": "hot-client"},
            json={"sku": "SKU-1", "quantity": 1, "customer_id": "c1"},
        )
        r2 = client.post(
            "/api/orders",
            headers={"Idempotency-Key": "k2", "X-Client-Id": "hot-client"},
            json={"sku": "SKU-1", "quantity": 1, "customer_id": "c1"},
        )
        r3 = client.post(
            "/api/orders",
            headers={"Idempotency-Key": "k3", "X-Client-Id": "hot-client"},
            json={"sku": "SKU-1", "quantity": 1, "customer_id": "c1"},
        )

        self.assertEqual(r1.status_code, 201)
        self.assertEqual(r2.status_code, 201)
        self.assertEqual(r3.status_code, 429)
        self.assertIn("Retry-After", r3.headers)


if __name__ == "__main__":
    unittest.main()
