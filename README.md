# Distributed Webhook Engine

A fault-tolerant, multi-tenant webhook delivery engine built with **Java 21** and **Spring Boot 3.4**, designed for reliable at-least-once delivery with backpressure, tenant fairness, and cryptographic authenticity.

See [ARCHITECTURE.md](./ARCHITECTURE.md) for the full system design, algorithm complexity analysis, and trade-offs.

---

## Key Features

- **HMAC-SHA256 Signing (`HmacSigner`)**: Signs outbound payloads (`t=<epochSeconds>,v1=<hex>`) with constant-time verification and replay-window validation.
- **Sliding-Window Circuit Breaker (`CircuitBreaker` + `SlidingWindowRingBuffer`)**: Per-endpoint `CLOSED -> OPEN -> HALF_OPEN` state machine backed by an $O(1)$ circular buffer tracking failure rates over the last $W$ calls.
- **Deficit Round Robin Scheduler (`DeficitRoundRobinScheduler`)**: Fair multi-tenant batch scheduling to prevent noisy-neighbor head-of-line blocking.
- **Token Bucket Rate Limiter (`TokenBucketRateLimiter`)**: Thread-safe, per-endpoint burst capacity and sustained RPS enforcement.
- **Exponential Backoff + Full Jitter (`ExponentialBackoffJitter`)**: Bounded retry delays (`random(0, min(maxDelay, baseDelay * multiplier^attempt))`) to eliminate thundering herds.
- **Idempotency Store (`IdempotencyStorePort`)**: Deduplicates `Idempotency-Key` submissions (`409 Conflict` on duplicates) using DynamoDB conditional `PutItem` (`attribute_not_exists(pk)`) or TTL-aware in-memory storage.
- **DLQ Replay & Observability**: `POST /api/v1/dlq/replay` for re-driving dead-lettered events and Micrometer metrics exposed at `/actuator/metrics`.
- **Hexagonal Adapters**:
  - **AWS**: `SqsWebhookQueueAdapter` (SQS + DLQ, 900s `DelaySeconds` cap), `DynamoDbWebhookRepositoryAdapter`, `DynamoDbIdempotencyStoreAdapter` (with LocalStack `endpoint-override` support).
  - **PostgreSQL**: `PostgresWebhookRepositoryAdapter` (`JdbcTemplate` + `schema.sql`).
  - **In-Memory**: Zero-dependency local/test adapters.

---

## API Endpoints

| Method | Path | Description |
| :--- | :--- | :--- |
| `POST` | `/api/v1/endpoints` | Register a webhook endpoint (URL, secret, RPS, burst) |
| `GET` | `/api/v1/endpoints/{id}` | Fetch endpoint configuration |
| `POST` | `/api/v1/webhooks/dispatch` | Submit a webhook event (supports `Idempotency-Key` header) |
| `GET` | `/api/v1/webhooks/{eventId}` | Inspect event delivery status (`PENDING`, `RETRY_SCHEDULED`, `DELIVERED`, `DEAD_LETTER`) |
| `GET` | `/api/v1/webhooks/{eventId}/attempts` | List all delivery attempts, HTTP codes, and latencies |
| `POST` | `/api/v1/dlq/replay` | Replay `DEAD_LETTER` events (optional `?endpointId=` filter) |
| `GET` | `/actuator/metrics` | Inspect Micrometer delivery counters and latency timers |

---

## Running Tests

```bash
mvn test
```

## Running with Docker Compose (LocalStack + PostgreSQL)

1. Start LocalStack (SQS + DynamoDB) and PostgreSQL 16:
   ```bash
   docker compose up -d
   ```
2. Run the application with the `docker` profile:
   ```bash
   mvn spring-boot:run -Dspring-boot.run.profiles=docker
   ```

## Load Testing with k6

With the application running on `http://localhost:8080`, run the steady + noisy-neighbor burst scenario:

```bash
k6 run loadtest/webhook-load-test.js
```

The script verifies `202 Accepted` ingestion under a constant `25 req/s` steady tenant alongside a `150 req/s` noisy-neighbor burst, enforcing `p(95) < 200ms`, `p(99) < 500ms`, and `< 1%` error thresholds.
