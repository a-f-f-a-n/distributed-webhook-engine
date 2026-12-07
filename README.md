# Distributed Webhook Engine

[![CI](https://github.com/a-f-f-a-n/distributed-webhook-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/a-f-f-a-n/distributed-webhook-engine/actions/workflows/ci.yml)

A fault-tolerant, multi-tenant **Java 21 / Spring Boot 3.4** webhook delivery engine built for reliable **at-least-once** delivery. It pairs a PostgreSQL transactional outbox with SQS visibility-timeout recovery, delivery lease fencing, Redis-backed distributed rate limiting, SSRF protection, and Prometheus/Grafana observability.

**Deep dives:** [Architecture & ADRs](./ARCHITECTURE.md) · [Measured Benchmarks](./BENCHMARKS.md)

---

## How It Works

```text
Client ──► ApiKeyAuthFilter (X-Api-Key + Redis/local tenant rate limit)
             │
             ▼
       WebhookController ──► PostgreSQL Tx (Idempotency + Event + Outbox)
                                    │
                                    ▼
                             OutboxPublisher (FOR UPDATE SKIP LOCKED + lease_token)
                                    │
                                    ▼
                               AWS SQS Queue (30s VisibilityTimeout, deferred ack)
                                    │
                                    ▼
       WebhookDeliveryEngine (Virtual Threads + Per-Endpoint Concurrency Cap)
         ├── Circuit Breaker (sliding window) + Redis/Local Token Bucket
         ├── AES-256-GCM Secret Decrypt + HMAC-SHA256 Signing
         └── Apache HttpClient 5 (connect-time DNS pinning, wall-clock deadline, no redirects)
```

---

## Key Features

### Delivery Guarantees
- **Transactional Outbox**: Persists idempotency keys, events, delivery attempts, and outbox rows atomically in PostgreSQL (`Flyway V1–V5`), published via `FOR UPDATE SKIP LOCKED` with `lease_token` fencing and scheduled retention pruning.
- **Poison Row Isolation & Outage Resilience**: Malformed outbox rows are isolated and dead-lettered individually without rolling back healthy rows in the same batch; transient SQS outages retry with capped backoff.
- **Deferred Queue Ack & Lease Fencing**: Messages are deleted from SQS only after a durable outcome is persisted; monotonic `version` fencing prevents expired workers from overwriting newer state or recording duplicate attempts.
- **Safe Retries & DLQ Replay**: Retries `5xx`, `408`, `429`, and network errors with full-jitter exponential backoff; sends permanent `4xx` and poison crypto errors straight to the DLQ and tracks `replayGeneration` across replays.
- **Tenant-Scoped Idempotency**: SHA-256 request fingerprinting returns `202` on identical replays and `409 Conflict` on mismatched payloads.

### Resilience & Concurrency
- **Non-Blocking Virtual Threads**: Bounded concurrency (`Semaphore(32)` global, `8` max in-flight per endpoint) on Java 21 virtual threads with graceful shutdown and a multi-threaded scheduling pool.
- **Distributed Rate Limiting & Isolation**: Redis Lua-backed [`RedisTokenBucketRateLimiter`](src/main/java/com/webhook/engine/resilience/RedisTokenBucketRateLimiter.java) enforces global per-endpoint and per-tenant limits across instances (with local fallback), paired with per-JVM sliding-window circuit breakers (`CLOSED → OPEN → HALF_OPEN`).

### Security
- **Auth & Tenant Isolation**: Constant-time `X-Api-Key` verification, server-derived `tenantId`, strict ownership checks across every endpoint, and isolated Actuator endpoints on port `8081`.
- **Secrets at Rest**: Signing secrets are encrypted with **AES-256-GCM** and redacted from API responses; the `prod` profile fails fast if default secrets, default API keys, or `allow-private-targets` are enabled.
- **SSRF Protection**: Blocks loopback, private, link-local, cloud metadata (`169.254.169.254`), reserved IPv4, and IPv6 transition ranges (IPv4-mapped, NAT64, 6to4, Teredo), enforced at connect time via Apache HttpClient 5 `DnsResolver` with redirects disabled, a wall-clock abort deadline, and a 16 KB non-2xx response abort cap.

---

## Measured Performance & Observability

### Single-Instance `k6` Isolation Benchmark
Tested on a 2 vCPU / 7.8 GiB RAM Linux host against PostgreSQL 16 + LocalStack 3.8 SQS (`30s` steady tenant at `25 req/s` alongside a noisy neighbor bursting to `150 req/s`):

| Metric | Result |
| :--- | :--- |
| Total requests / Accepted dispatches | **3,840** (`127.1 req/s`) / **3,369** (`202 Accepted`) |
| Steady tenant error rate under burst | **0.00%** (`0 / 751`) — isolated from noisy neighbor |
| Ingress latency (`p95` / `p99`) | **81.99 ms** / **207.59 ms** |
| Server errors (`5xx`) / Failed outbox rows | **0** / **0** (full outbox drain in `38s`) |

### Horizontal Scaling (2 Instances + Shared Redis)
Two engine instances (`:8080` and `:8082`) sharing PostgreSQL 16, LocalStack SQS, and Redis 7 on the same 2-vCPU host:
- **1,500 concurrent dispatches** round-robined across both instances: **1,500 / 1,500 unique deliveries**, **0 duplicates**, **79.2 req/s** ingest (`p50 = 267.1 ms`, `p95 = 456.9 ms`).
- **Global Redis rate limit (`10 req/s`, `10` burst)** across both instances: **19** deliveries in the first `1.1s` (matching a single global bucket rather than `2x` per-JVM bursts).

![Grafana Dashboard](docs/images/grafana-dashboard.png)

See [`BENCHMARKS.md`](./BENCHMARKS.md) for the full methodology, hardware specs, and Prometheus metrics.

---

## Quickstart

### 1. Run Tests, Static Analysis & Coverage Gate
Runs unit tests, PostgreSQL / LocalStack SQS / Redis Testcontainers integration tests, SpotBugs, and the 70% JaCoCo line-coverage gate:
```bash
mvn verify
```

### 2. Start Local Stack (PostgreSQL + LocalStack SQS + Redis + Prometheus + Grafana)
```bash
docker compose up -d
mvn spring-boot:run -Dspring-boot.run.profiles=docker
```

| Service | URL | Notes |
| :--- | :--- | :--- |
| API & Swagger UI | `http://localhost:8080/swagger-ui.html` | Public API port |
| Health & Prometheus Metrics | `http://localhost:8081/actuator/prometheus` | Isolated management port |
| Prometheus | `http://localhost:9090` | Scrapes `:8081/actuator/prometheus` |
| Grafana | `http://localhost:3000` | `admin` / `admin` · auto-provisioned **Distributed Webhook Engine** dashboard |

### 3. Run the End-to-End Demo
```bash
chmod +x scripts/demo.sh
./scripts/demo.sh
```

Or send a single signed webhook manually:
```bash
# 1. Register an endpoint
EP_ID=$(curl -sf -X POST http://localhost:8080/api/v1/endpoints \
  -H "Content-Type: application/json" \
  -H "X-Api-Key: dev-api-key" \
  -d '{"targetUrl":"https://httpbin.org/post","signingSecret":"whsec_demo_secret_123","maxRequestsPerSecond":10,"burstCapacity":20}' \
  | jq -r '.id')

# 2. Dispatch an event
curl -sf -X POST http://localhost:8080/api/v1/webhooks/dispatch \
  -H "Content-Type: application/json" \
  -H "X-Api-Key: dev-api-key" \
  -H "Idempotency-Key: order-1001" \
  -d "{\"endpointId\":\"$EP_ID\",\"eventType\":\"order.paid\",\"payload\":\"{\\\"amount\\\":4200}\"}" | jq .
```

---

## API Reference

All `/api/v1/*` endpoints require the `X-Api-Key` header.  
Default dev keys: `dev-api-key` (`tenant-default`) and `tenant-b-key` (`tenant-b`).

### Endpoints
| Method | Path | Description |
| :--- | :--- | :--- |
| `POST` | `/api/v1/endpoints` | Register an endpoint (SSRF-validated, secret encrypted & redacted) |
| `GET` | `/api/v1/endpoints/{id}` | Fetch endpoint metadata (owner tenant only) |
| `PATCH` | `/api/v1/endpoints/{id}?enabled=false` | Enable or disable an endpoint (invalidates cache) |

### Webhooks & Delivery History
| Method | Path | Description |
| :--- | :--- | :--- |
| `POST` | `/api/v1/webhooks/dispatch` | Queue a webhook event (supports `Idempotency-Key`, max 200 KiB UTF-8) |
| `GET` | `/api/v1/webhooks/{eventId}` | Inspect event status (`PENDING`, `RETRY_SCHEDULED`, `DELIVERED`, `DEAD_LETTER`) |
| `GET` | `/api/v1/webhooks/{eventId}/attempts` | List delivery attempts across replay generations |

### Recovery & Observability
| Method | Path | Description |
| :--- | :--- | :--- |
| `POST` | `/api/v1/dlq/replay` | Replay `DEAD_LETTER` events for the authenticated tenant (`?endpointId=` optional) |
| `GET` | `/api/v1/outbox/stats` | View `pending`, `failed`, and `sent` outbox counts for the authenticated tenant |
| `POST` | `/api/v1/outbox/replay` | Reset `FAILED` outbox entries to `PENDING` for the authenticated tenant |
| `GET` | `:8081/actuator/health` | Liveness and readiness probes (isolated management port) |
| `GET` | `:8081/actuator/prometheus` | Prometheus scrape endpoint (counters, histograms, in-flight & outbox gauges) |

---

## Known Limitations

- **Process-Local Circuit Breaker & DRR State**: `RateLimiter` is shared globally across instances via Redis when `webhook.redis.enabled=true`, whereas `CircuitBreaker` and `DeficitRoundRobinScheduler` store state in-memory per JVM instance.
