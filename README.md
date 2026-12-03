# Distributed Webhook Engine

[![CI](https://github.com/a-f-f-a-n/distributed-webhook-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/a-f-f-a-n/distributed-webhook-engine/actions/workflows/ci.yml)

A fault-tolerant, multi-tenant **Java 21 / Spring Boot 3.4** webhook delivery engine built for reliable **at-least-once** delivery with deferred queue acknowledgement, transactional outbox, tenant isolation, SSRF protection, and observability.

See [ARCHITECTURE.md](./ARCHITECTURE.md) for the full system diagram, delivery guarantees, ADRs, and trade-offs.

---

## Key Capabilities

- **Delivery Correctness**:
  - Deferred queue acknowledgement (`QueueMessage` + `VisibilityTimeout` recovery) & malformed poison-pill isolation.
  - PostgreSQL **Flyway** schema (`V1__init.sql`) + **Transactional Outbox** (`FOR UPDATE SKIP LOCKED`) with exponential retry backoff.
  - Optimistic state-machine versioning (`version` + terminal-state guard) & `replayGeneration` tracking across DLQ replays.
  - Tenant-scoped, SHA-256 request-fingerprinted `Idempotency-Key` (`202` replay on identical payload, `409 Conflict` on mismatch).
- **Resilience & Concurrency**:
  - Bounded Java 21 **Virtual-Thread** worker pool (`Semaphore(32)`) + **Deficit Round Robin** fair tenant scheduler.
  - **Sliding-Window Ring Buffer** `CircuitBreaker` (`CLOSED -> OPEN -> HALF_OPEN`), per-endpoint `TokenBucketRateLimiter`, and full-jitter `ExponentialBackoffJitter`.
  - Retryable (`0/408/429/5xx`) vs. permanent (`4xx`) HTTP classification.
- **Security**:
  - `X-Api-Key` constant-time authentication (`ApiKeyAuthFilter`) with server-derived `tenantId`, per-tenant API rate limiting, and cross-tenant ownership checks (`401`/`403`/`404`).
  - **AES-256-GCM** secret encryption at rest (`SecretEncryptor`) & secret redaction in API responses (`EndpointResponse`).
  - **SSRF Protection** (`UrlValidator` + Apache HttpClient 5 connect-time `DnsResolver` IP pinning + disabled redirects + 16 KB bounded response abort) & case-insensitive `X-Webhook-*` header protection.
- **Observability & Tooling**:
  - Micrometer + **Prometheus** (`http://localhost:8081/actuator/prometheus`), health/readiness probes (`http://localhost:8081/actuator/health`), provisioned **Grafana** dashboard, **OpenAPI / Swagger UI** (`/swagger-ui.html`), Docker Compose (LocalStack + PostgreSQL + Prometheus + Grafana), and `k6` load tests (measured results in [`BENCHMARKS.md`](BENCHMARKS.md)).

---

## Quickstart

### 1. Run Tests
```bash
mvn test
```

### 2. Run Locally with Docker Compose (LocalStack + PostgreSQL + Prometheus + Grafana)
```bash
docker compose up -d
mvn spring-boot:run -Dspring-boot.run.profiles=docker
```
- **Swagger UI**: `http://localhost:8080/swagger-ui.html`
- **Actuator / Prometheus Metrics**: `http://localhost:8081/actuator/prometheus`
- **Prometheus**: `http://localhost:9090`
- **Grafana**: `http://localhost:3000` (`admin` / `admin`, auto-provisioned `Distributed Webhook Engine` dashboard)

### 3. Run the End-to-End Demo
```bash
chmod +x scripts/demo.sh
./scripts/demo.sh
```

---

## API Reference (Requires `X-Api-Key` Header)

Default dev keys in `application.yml`: `dev-api-key` (`tenant-default`) and `tenant-b-key` (`tenant-b`).

| Method | Path | Description |
| :--- | :--- | :--- |
| `POST` | `/api/v1/endpoints` | Register a webhook endpoint (SSRF-validated, secret encrypted & redacted) |
| `GET` | `/api/v1/endpoints/{id}` | Fetch endpoint metadata (owner tenant only) |
| `PATCH` | `/api/v1/endpoints/{id}?enabled=false` | Enable or disable an endpoint (owner tenant only, invalidates cache) |
| `POST` | `/api/v1/webhooks/dispatch` | Submit a webhook event (supports `Idempotency-Key` header) |
| `GET` | `/api/v1/webhooks/{eventId}` | Inspect event delivery status (`PENDING`, `RETRY_SCHEDULED`, `DELIVERED`, `DEAD_LETTER`) |
| `GET` | `/api/v1/webhooks/{eventId}/attempts` | List delivery attempts across replay generations |
| `POST` | `/api/v1/dlq/replay` | Replay `DEAD_LETTER` events for the authenticated tenant |
| `GET` | `/api/v1/outbox/stats` | Inspect `pending`/`failed`/`sent` outbox counts for the authenticated tenant |
| `POST` | `/api/v1/outbox/replay` | Replay `FAILED` outbox entries for the authenticated tenant |
| `GET` | `:8081/actuator/prometheus` | Prometheus scrape endpoint (isolated management port) |

---

## Known Limitations

- **Process-Local Resilience State**: `DeficitRoundRobinScheduler`, `TokenBucketRateLimiter`, and `CircuitBreaker` are process-local (`ConcurrentHashMap`). Multi-instance deployments require consistent-hashed routing or Redis-backed coordination for global limits.
- **DynamoDB Adapter**: Conditional `PutItem` enforces idempotency and optimistic state transitions, but unlike the PostgreSQL adapter, DynamoDB does not participate in a single cross-store transaction with SQS.
