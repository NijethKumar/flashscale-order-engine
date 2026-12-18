# FlashScale Order & Inventory Engine

A high-concurrency, fault-tolerant e-commerce order reservation and asynchronous fulfillment service built to demonstrate production distributed-systems patterns aligned with Amazon / AWS backend engineering.

## Architecture

```mermaid
flowchart LR
    Client["Client / Checkout"] -->|"POST /api/orders (Idempotency-Key)"| RL["Token Bucket Rate Limiter"]
    RL -->|"429 Retry-After"| Client
    RL -->|"Allowed"| API["Order API (Flask)"]
    API -->|"Atomic OCC + Outbox TX"| DB[("SQLite WAL Store")]
    Worker["Outbox Worker"] -->|"Poll Pending Events"| DB
    Worker -->|"Guarded Call"| CB["Circuit Breaker"]
    CB -->|"Fulfill / Payment"| Downstream["Payment / Fulfillment"]
    Worker -->|"Max Retries Exhausted"| DLQ["Dead-Letter Queue (DLQ)"]
    DLQ -->|"POST /api/dlq/:id/replay"| Worker
    API --> Metrics["/metrics (p50, p95, p99)"]
```

## Key Distributed-Systems Patterns Implemented

- **Optimistic Concurrency Control (OCC):** Prevents overselling during flash-sale spikes (`UPDATE products SET stock = stock - ?, version = version + 1 WHERE sku = ? AND version = ? AND stock >= ?`) with bounded jittered retries.
- **Idempotency Keys + Payload Hashing:** Safe network retries (`Idempotency-Key` header) return the original order (`200 OK`, `idempotent_replay: true`) without double-charging or deducting stock twice, while rejecting mismatched payload reuse with `409 Conflict`.
- **Transactional Outbox + Exponential Backoff & DLQ:** Orders and outbox events commit in a single atomic SQLite WAL transaction. A background worker delivers events with exponential backoff + jitter and routes permanently failing events to `DEAD_LETTER` with one-click/API replay (`/api/dlq/<event_id>/replay`).
- **Token Bucket Rate Limiter:** Per-client thread-safe burst & refill enforcement returning standard `429 Too Many Requests` + `Retry-After` headers.
- **Circuit Breaker (`CLOSED` -> `OPEN` -> `HALF_OPEN`):** Protects downstream fulfillment dependencies from cascading failures.
- **Observability:** `/health` and `/metrics` endpoints exposing request counters and p50/p95/p99 latency percentiles, plus a built-in live dashboard at `/`.

## AWS Production Mapping

| Local Component | Production AWS Equivalent |
| --- | --- |
| Token Bucket Rate Limiter | Amazon API Gateway Usage Plans / WAF Rate-Based Rules |
| SQLite OCC (`version` check) | Amazon DynamoDB Conditional Writes (`attribute_exists` / `version = :v`) |
| Transactional Outbox + Worker | DynamoDB Streams / Amazon SQS + AWS Lambda |
| Dead-Letter Queue + Replay | Amazon SQS DLQ + Redrive Policy |
| `/metrics` & `/health` | Amazon CloudWatch Metrics & ALB Target Health Checks |

## Quick Start

```bash
pip install -r requirements.txt
python -m app.server
```

Open `http://localhost:8080` for the live dashboard, or call the REST API:

```bash
# Create or update inventory
curl -X POST http://localhost:8080/api/products \
  -H "Content-Type: application/json" \
  -d '{"sku":"ECHO-DOT-5","name":"Echo Dot 5th Gen","price_cents":4999,"stock":25}'

# Place an idempotent order
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-req-001" \
  -d '{"sku":"ECHO-DOT-5","quantity":1,"customer_id":"cust-42"}'

# Inspect metrics
curl http://localhost:8080/metrics
```

## Running Tests & Concurrency Benchmark

```bash
python -m unittest discover -s tests -v
python -m scripts.benchmark
```

## License

MIT
