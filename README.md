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
  OutboxPublisher         ──► Claims pending rows (FOR UPDATE SKIP LOCKED + lease_token) → sends to SQS
         │
         ▼
  AWS SQS                 ──► Buffers work with a 30s visibility timeout (deleted only after DB commit)
         │
         ▼
  WebhookDeliveryEngine   ──► Delivers on Virtual Threads (max 32 global / 8 per endpoint)
                                ├── Checks Circuit Breaker & Redis/local Token Bucket rate limit
                                ├── Decrypts signing secret (AES-256-GCM) & signs payload (HMAC-SHA256)
                                └── Sends HTTP POST with connect-time SSRF pinning & wall-clock timeout
```

### Why this matters
- **No lost events on crashes or SQS outages:** Events commit to PostgreSQL first (`202 Accepted`). If SQS is unreachable, the outbox retries with capped backoff.
- **No duplicate side effects on retries:** An `Idempotency-Key` with SHA-256 request fingerprinting returns `202` for identical retries and `409 Conflict` if the payload changed.
- **No stuck workers or stale overwrites:** Every delivery claim uses optimistic `version` fencing, and slow receivers are cut off by a hard wall-clock deadline.

---

## Key Features

### Reliability
- **Transactional Outbox (`Flyway V1–V5`):** Idempotency keys, events, delivery attempts, and outbox rows commit atomically. Poison outbox rows are isolated and dead-lettered individually without blocking healthy rows in the same batch.
- **Deferred Queue Ack & Lease Fencing:** SQS messages are deleted only after a durable outcome is written to PostgreSQL. Expired workers lose by `version` mismatch instead of overwriting newer state.
- **Smart Retries & DLQ Replay:** Retries `5xx`, `408`, `429`, and network errors using full-jitter exponential backoff. Permanent `4xx` responses and unrecoverable crypto errors go straight to the Dead Letter Queue (DLQ) and can be replayed by tenant or endpoint.

### Scale & Isolation
- **Java 21 Virtual Threads:** Bounded concurrency (`32` global in-flight deliveries, `8` max per endpoint) keeps one slow receiver from starving other tenants.
- **Distributed Rate Limiting:** When Redis is enabled, a Lua-backed token bucket enforces global per-endpoint and per-tenant limits across all engine instances (falling back to an in-memory bucket when Redis is disabled).
- **Circuit Breakers:** Per-JVM sliding-window circuit breakers (`CLOSED → OPEN → HALF_OPEN`) pause traffic to failing endpoints.

### Security
- **Tenant Isolation:** Constant-time `X-Api-Key` checks, server-derived `tenantId`, and strict ownership validation on every endpoint.
- **Secrets at Rest:** Webhook signing secrets are encrypted with **AES-256-GCM** and never returned by the API.
- **SSRF Protection:** Blocks loopback, private, link-local, cloud metadata (`169.254.169.254`), and IPv6 transition ranges at DNS resolution time, with HTTP redirects disabled.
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

Measured on a 2 vCPU / 7.8 GiB RAM Linux host against PostgreSQL 16, LocalStack 3.8 SQS, and Redis 7:

- **Noisy-Neighbor Isolation (`k6`, 30s):** A steady tenant (`25 req/s`) ran alongside a bursting tenant (`150 req/s`). Out of **3,840** total requests (**3,369** accepted), the steady tenant saw **0.00% errors** (`0 / 751`), `p95 = 81.99 ms` ingress latency, and `0` failed outbox rows.
- **2-Instance Horizontal Scaling:** Two engine instances (`:8080` and `:8082`) sharing PostgreSQL, SQS, and Redis processed **1,500 / 1,500 unique deliveries** with **0 duplicates** (`79.2 req/s` ingest). With a global Redis rate limit of `10 req/s` (`10` burst), both instances combined delivered **19** requests in `1.1s` (proving shared global throttling).

![Grafana Dashboard](docs/images/grafana-dashboard.png)

Full methodology and metrics are in [`BENCHMARKS.md`](./BENCHMARKS.md).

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

- **Per-JVM Circuit Breaker & DRR Scheduler:** While `RateLimiter` is shared globally via Redis (`webhook.redis.enabled=true`), `CircuitBreaker` and `DeficitRoundRobinScheduler` hold state in local JVM memory per worker instance.
