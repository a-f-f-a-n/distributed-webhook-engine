# Load Test & Benchmark Results

All numbers below were measured directly by running [`loadtest/webhook-load-test.js`](loadtest/webhook-load-test.js) via `grafana/k6` against the Spring Boot application (`--spring.profiles.active=docker`) backed by PostgreSQL 16 (`postgres:16-alpine`), LocalStack 3.8 SQS (`localstack/localstack:3.8`), and a local Python HTTP receiver (`127.0.0.1:9999`).

## Environment

| Component | Specification / Version |
| --- | --- |
| CPU | 2 vCPU (`nproc = 2`) |
| Memory | 7.8 GiB RAM (`free -h`) |
| JVM | OpenJDK 21.0.13.0.3 (`21.0.13.0.3+1-1-24.04.1-Ubuntu`) |
| Database | PostgreSQL 16.16 (`postgres:16-alpine`) + Flyway migrations `V1`–`V3` |
| Queue | LocalStack 3.8 SQS (`webhooks-queue`, `webhooks-dlq`) |
| Load Generator | `grafana/k6` (`docker run --rm --network host`) |

## Test Profile (`loadtest/webhook-load-test.js`)

- **`steady_tenant`**: Constant arrival rate of `25 req/s` for `30s` (10–50 VUs).
- **`noisy_neighbor_burst`**: Ramping arrival rate from `10 req/s` → `150 req/s` (`10s`), held at `150 req/s` (`10s`), ramped down to `10 req/s` (`10s`) (20–100 VUs).
- **Target**: Local HTTP 200 receiver (`TARGET_URL=http://127.0.0.1:9999/webhook`, `webhook.security.allow-private-targets=true`).

## Measured Results (30.3s Run)

### HTTP Ingress & Latency (`k6`)

| Metric | Measured Value | Threshold / Notes |
| --- | --- | --- |
| Total HTTP requests (`http_reqs`) | **3,852** (`127.07 req/s`) | 2 setup requests (`201`) + 3,850 dispatches |
| Accepted dispatches (`202 Accepted`) | **2,895** (`95.50 req/s`) | 75.19% of dispatches |
| Ingress rate-limited (`429 Too Many Requests`) | **955** (`24.79%`) | Expected tenant ingress throttling during `150 req/s` burst |
| Server errors (`5xx`) | **0** (`0.00%`) | Zero internal errors under burst load |
| Overall latency (`avg` / `med`) | **23.15 ms** / **19.11 ms** | `min = 465.64 µs`, `max = 259.96 ms` |
| Accepted (`202`) latency (`avg` / `med`) | **29.78 ms** / **24.38 ms** | `p(90) = 53.84 ms`, `p(95) = 70.08 ms` |
| `p(95)` latency (all requests) | **62.92 ms** | Passed (`< 200 ms`) |
| `p(99)` latency (all requests) | **101.50 ms** | Passed (`< 500 ms`) |

> **Note on `http_req_failed` threshold:** `k6` flagged `http_req_failed` (`24.79% > 1%`) because the `noisy_neighbor_burst` scenario intentionally drives `150 req/s` against a tenant-scoped ingress rate limiter, producing `955` HTTP `429 Too Many Requests` responses (verified via `http_server_requests_seconds_count{status="429"}` in `/actuator/prometheus`) with `0` HTTP `5xx` errors.

### Outbox & Delivery Verification (`/actuator/prometheus` & `/api/v1/outbox/stats`)

- **Outbox persistence**: All `2,895` accepted events were atomically persisted to PostgreSQL (`webhook_events` + `webhook_outbox` + `webhook_idempotency`) and drained asynchronously to LocalStack SQS with `0` failed outbox entries (`webhook_outbox_failed = 0.0`).
- **End-to-end delivery**: All sampled deliveries to the target receiver succeeded with `webhook_delivery_failure_total = 0.0`, `webhook_delivery_dlq_total = 0.0`, and `webhook_delivery_circuit_open_total = 0.0`.
- **Prometheus & Grafana**: `/actuator/prometheus` exposed `webhook_delivery_latency_seconds_bucket` histogram buckets, `webhook_delivery_in_flight`, `webhook_outbox_pending`, and `webhook_outbox_failed`, and Grafana provisioned the `Distributed Webhook Engine` dashboard (`uid: distributed-webhook-engine`).
