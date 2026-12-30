# Distributed Webhook Engine

[![CI](https://github.com/a-f-f-a-n/distributed-webhook-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/a-f-f-a-n/distributed-webhook-engine/actions/workflows/ci.yml)

A fault-tolerant, multi-tenant **Java 21 / Spring Boot** service for reliable **at-least-once** webhook delivery.

Instead of firing HTTP requests directly from an API handler (and losing events when a receiver is down or a worker crashes), every accepted webhook is saved transactionally in PostgreSQL, published to SQS via a background outbox, and delivered asynchronously on Java 21 virtual threads with rate limiting, circuit breaking, HMAC signing, and SSRF protection.

**Deep dives:** [Architecture & Design Decisions](./ARCHITECTURE.md) · [Benchmarks](./BENCHMARKS.md)

---

## How a Webhook Moves Through the System

```text
  1. Client POSTs webhook
         │
         ▼
  ApiKeyAuthFilter        ──► Validates X-Api-Key, derives tenantId, enforces per-tenant API rate limit
         │
         ▼
  WebhookController       ──► Saves Idempotency Key + Event + Outbox row in one PostgreSQL transaction
         │
         ▼
  OutboxPublisher         ──► Claims batches (FOR UPDATE SKIP LOCKED + lease_token) → SendMessageBatch to SQS
         │
         ▼
  AWS SQS                 ──► Buffers work (30s visibility, multi-page poll, batched deletes, visibility reschedules)
         │
         ▼
  WebhookDeliveryEngine   ──► Virtual Threads (32 global / adaptive TCP Vegas per-endpoint cap)
                                ├── Circuit Breaker (SIEVE-bounded) + Lock-Free GCRA (Redis optional batch lease)
                                ├── Cached AES-256-GCM KeySpec + streaming HMAC-SHA256 signing
                                └── Apache HttpClient 5 (DNS pinning, HashedTimingWheel deadline, chunked 2xx keep-alive)
```

### Why this matters
- **No lost events on crashes or SQS outages:** Events commit to PostgreSQL first (`202 Accepted`). If SQS is unreachable, the outbox retries with capped backoff.
- **No duplicate side effects on retries:** An `Idempotency-Key` with streaming SHA-256 fingerprinting (single atomic upsert) returns `202` for identical retries and `409 Conflict` if the payload changed.
- **No stuck workers or stale overwrites:** Every delivery claim uses optimistic `version` fencing, and slow receivers are cut off by an `O(1)` `HashedTimingWheel` wall-clock deadline.

---

## Key Features

### Reliability
- **Transactional Outbox (`Flyway V1–V7`):** Idempotency keys, events, delivery attempts, and outbox rows commit atomically, backed by a partial covering index (`WHERE status = 'PENDING'`), tenant index, and reconciliation index. Poison outbox rows are isolated individually without blocking healthy rows in the same batch.
- **Automated Stuck-Event Reconciliation:** `EventReconciler` periodically sweeps overdue `PENDING` / `RETRY_SCHEDULED` events that have no active lease or `PENDING` / `FAILED` outbox row, dead-lettering expired events and atomically re-enqueueing stranded ones.
- **Batched Outbox & SQS Pipeline:** `OutboxPublisher` forwards raw JSON directly via UTF-8 byte-budgeted `SendMessageBatch` (with split fallback on `BatchRequestTooLongException`), retries transient SQS `4xx` errors (`KmsThrottled`, `RequestThrottled`), batches `markSentBatch` updates, and drains up to 10 rounds per tick. `WebhookDeliveryEngine` uses multi-page polling, batched `acknowledgeBatch` deletes, and zero-DB-write SQS `ChangeMessageVisibility` rescheduling when rate-limited or circuit-open.
- **Deferred Queue Ack & Lease Fencing:** SQS messages are deleted only after a durable outcome is written to PostgreSQL. Expired workers lose by `version` mismatch instead of overwriting newer state.
- **Smart Retries & DLQ Replay:** Retries `5xx`, `408`, `429`, and network errors using full-jitter exponential backoff. Permanent `4xx` responses and unrecoverable crypto errors go straight to the Dead Letter Queue (DLQ) and can be replayed by tenant or endpoint.

### Scale & Isolation
- **Java 21 Virtual Threads & Adaptive Concurrency:** Bounded concurrency (`32` global) with per-endpoint **TCP Vegas** delay-based concurrency (`2–16`, starting at `8`) and client-side `429` AIMD pacing inside `AdaptiveEndpointController`.
- **Lock-Free GCRA Rate Limiting:** Uses single-scalar **GCRA** (Generic Cell Rate Algorithm) locally via `AtomicLong` CAS and globally in Redis via an atomic single-key Lua script (`500ms` timeout, optional local batch token leasing via `webhook.redis.rate-limit-lease-batch-size`, scaled local fallback via `webhook.redis.fallback-rate-divisor`, and `webhook.ratelimit.redis.fallback` metric).
- **SIEVE-Bounded Caches & Circuit Breakers:** Endpoint metadata (with lazily cached decrypted `SecretKeySpec` and Redis Pub/Sub cross-instance invalidation on updates), rate-limit states, and sliding-window circuit breakers (`CLOSED → OPEN → HALF_OPEN`) use a lock-free-hit **SIEVE** cache.

### Security
- **Tenant Isolation & `O(1)` Auth:** Random-peppered HMAC-SHA256 `X-Api-Key` index lookup plus constant-time equality verification, server-derived `tenantId`, and strict ownership checks on every endpoint.
- **Secrets at Rest:** Webhook signing secrets are encrypted with **AES-256-GCM** (reusing thread-local `Cipher` / `Mac` / `MessageDigest`) and never returned by the API.
- **SSRF Protection:** Blocks loopback, private, link-local, cloud metadata (`169.254.169.254`), and IPv6 transition ranges at DNS resolution time, with HTTP redirects disabled and chunked `2xx` keep-alive reuse guarded by a bounded 150 ms drain abort.
- **Production Guardrails:** The `prod` profile refuses to start if default API keys, default encryption secrets, or `allow-private-targets` are still enabled.

---

## Quickstart

**Prerequisites:** Java 21, Maven, and Docker.

### 1. Start Infrastructure & Run the Engine
```bash
docker compose up -d
mvn spring-boot:run -Dspring-boot.run.profiles=docker
```

This starts PostgreSQL 16, LocalStack (SQS), Redis 7, Prometheus, and Grafana, then boots the engine:

| What | URL | Notes |
| :--- | :--- | :--- |
| **API & Swagger UI** | `http://localhost:8080/swagger-ui.html` | Public API port |
| **Health & Metrics** | `http://localhost:8081/actuator/prometheus` | Isolated management port |
| **Prometheus** | `http://localhost:9090` | Scrapes `:8081/actuator/prometheus` |
| **Grafana** | `http://localhost:3000` | Login: `admin` / `admin` (pre-loaded dashboard) |

### 2. Send Your First Webhook
Run the included end-to-end demo script:
```bash
chmod +x scripts/demo.sh
./scripts/demo.sh
```

Or register an endpoint and dispatch an event manually:
```bash
# 1. Register a webhook endpoint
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

### 3. Run Tests & Quality Gates
Runs unit tests, Testcontainers integration tests (PostgreSQL, LocalStack SQS, Redis), SpotBugs static analysis, and the 70% JaCoCo coverage gate:
```bash
mvn verify
```

---

## API Reference

All `/api/v1/*` routes require an `X-Api-Key` header.  
Local dev keys: `dev-api-key` (`tenant-default`) and `tenant-b-key` (`tenant-b`).

| Area | Method & Path | Purpose |
| :--- | :--- | :--- |
| **Endpoints** | `POST /api/v1/endpoints` | Register an endpoint (SSRF-validated, secret encrypted) |
| | `GET /api/v1/endpoints/{id}` | Fetch endpoint metadata |
| | `PATCH /api/v1/endpoints/{id}?enabled=false` | Enable or disable an endpoint |
| **Webhooks** | `POST /api/v1/webhooks/dispatch` | Queue an event (supports `Idempotency-Key`, max 200 KiB) |
| | `GET /api/v1/webhooks/{eventId}` | Inspect event status (`PENDING`, `RETRY_SCHEDULED`, `DELIVERED`, `DEAD_LETTER`) |
| | `GET /api/v1/webhooks/{eventId}/attempts` | View delivery attempt history across replays |
| **Recovery** | `POST /api/v1/dlq/replay` | Replay `DEAD_LETTER` events (`?endpointId=` optional) |
| | `GET /api/v1/outbox/stats` | Check `pending`, `failed`, and `sent` outbox counts |
| | `POST /api/v1/outbox/replay` | Reset `FAILED` outbox rows to `PENDING` |
| **Ops (`:8081`)** | `GET /actuator/health` | Liveness and readiness probes |
| | `GET /actuator/prometheus` | Prometheus metrics scrape endpoint |

---

## Benchmarks & Observability

Measured on a 2 vCPU / 7.8 GiB RAM Linux host against PostgreSQL 16 (`V1`–`V7`, HikariCP `16`), LocalStack 3.8 SQS, and Redis 7 (reproducible via [`loadtest/run-benchmarks.sh`](./loadtest/run-benchmarks.sh); raw outputs in [`loadtest/results/`](./loadtest/results/)):

- **Before (`e66bf1a`) vs. After (`10d6d55`) (`k6`, 30s):** Outbox drain dropped **`69.90s` → `0.94s` (`74.4×` faster)** with **`0` extra outbox rows** (vs. `1,552`), full delivery drain dropped **`149.72s` → `105.53s`** (`6.68s` above the `98.85s` `20 req/s` floor), virtual pacing cut queue polling **`33,001` → `10,089` (`3.00×`/delivery)**, visibility batch calls **`4,937` → `845` (`5.84×` fewer)**, and GC allocation **`1,968` → `1,187 MiB` (`−39.7%`)**, improving **`steady` E2E `p50` `15.93s` → `10.30s` (`p95` `28.24s` → `15.56s`, `max` `31.16s` → `15.90s`)** with **`3,368 / 3,368` delivered** (`0` duplicates).
- **Uncapped Multi-Tenant Throughput (`k6`, 30s, `120 req/s`, `a553e39`):** `3,602 / 3,602` accepted (`p95 = 169.73 ms`, `k6 exit 0`), drained in **`13.58s`** (`E2E p50 = 12.45s`, `max = 21.79s`, `0` duplicates, `G1 Old Gen = 44.18 MiB`).
- **Sustained Mixed-Receiver Resilience (`k6`, 3m, `a553e39`):** `drainStatus = COMPLETE` in **`246.72s`** (`7,200` `DELIVERED`, `2` `DEAD_LETTER`, `0` lost, `0` duplicates; `healthy` ingress `p95 = 52.90 ms`), delivering `/fast` (`3,601 / 3,601`, `p50 130 ms`, **`p95 296 ms`** — down from `32.01 s`), `/slow` (`1,621 / 1,621`, `p95 865 ms`), and chunked `/trickle` (`360 / 360`, `p95 357 ms`) while batching `6,905` visibility reschedules into `1,342` API calls.
- **Horizontal Scaling (1 vs. 2 Instances, `10d6d55`):** Single-instance drained in **`15.28s`** (`52.98 eff req/s`); two instances (`:8080` + `:8082`) balanced **`791` / `709`** (`1,500 / 1,500` unique, `0` missing, `0` duplicates, **`10.81s` drain**), enforced a shared **`10 req/s` Redis limit** (`20` delivered in `1.1s`, full `30 / 30` drain in **`1.74s`**), and propagated a Redis Pub/Sub endpoint disable (`409 Conflict`) in **`250 ms`**.
- **Microbenchmarks (32 virtual threads, `a1fc32d`):** `HashedTimingWheel` **`3.15×`** faster than `ScheduledThreadPoolExecutor` (`93.2×` lower p99), `SieveCache` **`1.34×`** faster than synchronized `LinkedHashMap` LRU, and CAS GCRA `0.96×` vs. per-bucket `synchronized` on 2 vCPUs.

Key tuning flags (defaults preserve strict correctness and LocalStack `3.8` compatibility):
- `webhook.engine.adaptive-concurrency-enabled=true` & `webhook.engine.vegas-rtt-ewma-alpha=0.2` (switch to `false` for fixed per-endpoint concurrency)
- `webhook.redis.rate-limit-lease-batch-size=1` (opt-in batch leasing e.g. `10` lowers Redis round-trips at higher throughput with looser cross-instance precision)
- `webhook.aws.sqs.fair-queue-enabled=false` (set `true` on real AWS Standard SQS queues to attach `MessageGroupId = tenantId`, falling back to `endpointId`, on main-queue sends)

![Grafana Dashboard](docs/images/grafana-dashboard.png)

Full phased investigation tables, methodology, caveats, and raw JSON links are in [`BENCHMARKS.md`](./BENCHMARKS.md).

---

## Codebase Map

```text
src/main/java/com/webhook/engine/
├── api/          REST controllers, DTOs, and exception handling
├── config/       Spring wiring, properties, and prod startup checks
├── domain/       Immutable WebhookEndpoint, WebhookEvent, and DeliveryAttempt models
├── port/         Hexagonal port interfaces (repository, outbox, queue, HTTP, idempotency)
├── adapter/      PostgreSQL, SQS, Apache HttpClient 5, and in-memory implementations
├── resilience/   Redis/local token buckets, circuit breaker, backoff jitter, DRR scheduler
├── security/     API key filter, AES-256-GCM secret encryption, HMAC signer, SSRF validator
└── service/      WebhookDeliveryEngine and OutboxPublisher
```

---

## Known Limitations

- **Per-JVM Circuit Breaker, Adaptive Concurrency & DRR Scheduler:** While `RateLimiter` is shared globally via Redis (`webhook.redis.enabled=true`), `CircuitBreaker`, `AdaptiveEndpointController`, and `DeficitRoundRobinScheduler` hold state in local JVM memory per worker instance.
