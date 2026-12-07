# Load Test & Benchmark Results

All numbers below were measured directly by running [`loadtest/webhook-load-test.js`](loadtest/webhook-load-test.js) via `grafana/k6` against the Spring Boot application (`--spring.profiles.active=docker`) backed by PostgreSQL 16 (`postgres:16-alpine`), LocalStack 3.8 SQS (`localstack/localstack:3.8`), and a local Python HTTP receiver (`127.0.0.1:9999`).

## Environment

| Component | Specification / Version |
| --- | --- |
| CPU | 2 vCPU (`nproc = 2`) |
| Memory | 7.8 GiB RAM (`free -h`) |
| JVM | OpenJDK 21.0.13.0.3 (`21.0.13.0.3+1-1-24.04.1-Ubuntu`) |
| Database | PostgreSQL 16.16 (`postgres:16-alpine`) + Flyway migrations `V1`–`V5` |
| Queue | LocalStack 3.8 SQS (`webhooks-queue`, `webhooks-dlq`) |
| Rate Limit Store | Redis 7 (`redis:7-alpine`, atomic Lua token bucket) |
| Load Generator | `grafana/k6` (`docker run --rm --network host`) |

## Test Profile (`loadtest/webhook-load-test.js`)

- **`steady_tenant`** (`X-Api-Key: dev-api-key` → `tenant-default`, `50 req/s` / `100` burst endpoint limit): Constant arrival rate of `25 req/s` for `30s` (10 VUs).
- **`noisy_neighbor_burst`** (`X-Api-Key: tenant-b-key` → `tenant-b`, `20 req/s` / `40` burst endpoint limit): Ramping arrival rate from `10 req/s` → `150 req/s` (`10s`), held at `150 req/s` (`10s`), ramped down to `10 req/s` (`10s`) (20–28 VUs).
- **Target**: Local HTTP 200 receiver (`TARGET_URL=http://127.0.0.1:9999/webhook`, `webhook.security.allow-private-targets=true`).

## Measured Results (30.2s Ingress + 38s Full Outbox Drain)

### HTTP Ingress, Latency & Tenant Fairness (`k6`, exit code `0`)

| Metric | Measured Value | Threshold / Notes |
| --- | --- | --- |
| Total HTTP requests (`http_reqs`) | **3,840** (`127.14 req/s`) | 2 setup requests (`201`) + 3,838 dispatches |
| Accepted dispatches (`202 Accepted`) | **3,369** (`111.54 req/s`) | 87.78% of all dispatches |
| **`steady_tenant` failures (`{tenant:steady}`)** | **0.00%** (`0 / 751`) | **Passed** (`rate==0`) — completely isolated from burst |
| `noisy_neighbor_burst` throttled (`429`) | **469** (`12.21%` overall) | Expected per-tenant ingress throttling at `150 req/s` |
| Overall latency (`avg` / `med`) | **29.26 ms** / **20.36 ms** | `min = 488.21 µs`, `max = 402.35 ms` |
| Accepted (`202`) latency (`avg` / `med`) | **32.93 ms** / **22.52 ms** | `p(90) = 60.76 ms`, `p(95) = 87.84 ms` |
| `p(95)` latency (all requests) | **81.99 ms** | **Passed** (`< 200 ms`) |
| `p(99)` latency (all requests) | **207.59 ms** | **Passed** (`< 500 ms`) |

### Outbox Drain & End-to-End Delivery Verification

After `k6` completed, `/api/v1/outbox/stats` was polled for both tenants until `pending == 0`:

- **Full outbox drain time**: **38 seconds** (`OUTBOX_DRAINED_IN_SEC=38`).
- **`tenant-default` (`steady_tenant`)**: `{"sent": 751, "failed": 0, "pending": 0}`.
- **`tenant-b` (`noisy_neighbor_burst`)**: `{"sent": 3036, "failed": 0, "pending": 0}` (`2,618` initial dispatches + `418` delivery-stage rate-limit reschedules).
- **Prometheus counters**: `webhook_outbox_pending = 0.0`, `webhook_outbox_failed = 0.0`, `webhook_delivery_failure_total = 0.0`, `webhook_delivery_dlq_total = 0.0`, `webhook_delivery_circuit_open_total = 0.0`, `webhook_delivery_rate_limited_total = 418.0`, `webhook_delivery_success_total = 1652.0` (with remaining in-flight SQS deliveries continuing cleanly with zero failures).

---

## Horizontal Scaling & Global Redis Rate Limiting (2 Instances)

Two Spring Boot instances (`:8080` and `:8082`, `--spring.profiles.active=docker`) were run concurrently on the same 2-vCPU host sharing PostgreSQL 16, LocalStack SQS, and Redis 7 (`webhook.redis.enabled=true`):

| Metric | Measured Value | Notes |
| --- | --- | --- |
| Concurrent dispatches (round-robin `:8080` / `:8082`) | **1,500** (`79.2 req/s` ingest) | `18.93s` ingest (`p50 = 267.1 ms`, `p95 = 456.9 ms`, `p99 = 1966.3 ms`) |
| Unique deliveries / Duplicate deliveries | **1,500 / 1,500** / **0 duplicates** | Full drain in `71.73s` with Postgres lease fencing + SQS visibility |
| Global Redis rate limit (`10 req/s`, `10` burst, 30 dispatches across both instances) | **19 delivered in `1.1s`** | Confirms shared global token bucket (~10 burst + ~10/s refill) instead of `2x` per-JVM bursts |

![Grafana Dashboard](docs/images/grafana-dashboard.png)
