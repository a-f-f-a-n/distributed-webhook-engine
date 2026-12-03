# Architecture & Design Trade-Offs

## 1. System Overview

`distributed-webhook-engine` is a fault-tolerant, multi-tenant webhook delivery system built on **Hexagonal Architecture (Ports & Adapters)**. The core orchestration engine (`WebhookDeliveryEngine`) is completely decoupled from transport, queueing, and persistence details so the exact same delivery pipeline runs in-memory for unit/integration tests or against **AWS SQS + DynamoDB + PostgreSQL** (via LocalStack or AWS).

```text
POST /api/v1/webhooks/dispatch (Idempotency-Key)
        │
        ▼
┌────────────────────────────┐     tryAcquire(ttl)     ┌─────────────────────────┐
│    WebhookController       │ ──────────────────────► │  IdempotencyStorePort   │
└────────────────────────────┘                         │ (DynamoDB / In-Memory)  │
        │                                              └─────────────────────────┘
        │ enqueue(event)
        ▼
┌────────────────────────────┐
│     WebhookQueuePort       │ (SQS + DLQ / In-Memory DelayQueue)
└────────────────────────────┘
        │
        │ poll(50)
        ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                       WebhookDeliveryEngine                             │
│                                                                         │
│  1. DeficitRoundRobinScheduler ──► Fair multi-tenant batching (10/tick) │
│  2. CircuitBreaker (RingBuffer) ─► Short-circuit unhealthy endpoints    │
│  3. TokenBucketRateLimiter     ──► Per-endpoint RPS & burst protection  │
│  4. HmacSigner (SHA-256)       ──► t=<epoch>,v1=<hex> + replay headers  │
│  5. JavaHttpWebhookClient      ──► Non-blocking/bounded HTTP timeouts   │
│  6. ExponentialBackoffJitter   ──► Delayed re-queue or DLQ on max tries │
└─────────────────────────────────────────────────────────────────────────┘
        │                                          │
        ▼                                          ▼
┌────────────────────────────┐         ┌──────────────────────────────────┐
│   WebhookRepositoryPort    │         │      Target Customer Server      │
│ (PostgreSQL / DynamoDB)    │         └──────────────────────────────────┘
└────────────────────────────┘
```

---

## 2. Core Algorithms & Complexity

| Component | Algorithm | Time Complexity | Space Complexity | Purpose |
| :--- | :--- | :--- | :--- | :--- |
| `SlidingWindowRingBuffer` | Fixed-size circular buffer | $O(1)$ per outcome | $O(W)$ per endpoint | Tracks failure rate over the last $W$ calls without allocation churn |
| `DeficitRoundRobinScheduler` | Deficit Round Robin (DRR) | $O(1)$ amortized | $O(T + Q)$ | Prevents noisy-neighbor head-of-line blocking across tenants |
| `TokenBucketRateLimiter` | Token Bucket (lazy refill) | $O(1)$ per check | $O(E)$ | Enforces per-endpoint burst capacity and sustained RPS |
| `ExponentialBackoffJitter` | Full Jitter (`random(0, cap)`) | $O(1)$ | $O(1)$ | Spreads retry storms evenly to avoid thundering herds |
| `HmacSigner` | HMAC-SHA256 + `MessageDigest.isEqual` | $O(L)$ payload length | $O(1)$ | Authenticates payloads and prevents timing/replay attacks |

---

## 3. Key Design Decisions & Trade-Offs

### A. At-Least-Once Delivery + Idempotency
- **Decision**: Guarantee **at-least-once** delivery rather than attempting distributed two-phase commits (2PC).
- **Ingestion Idempotency**: `Idempotency-Key` headers are claimed atomically via DynamoDB conditional `PutItem` (`attribute_not_exists(pk) OR expiresAt <= :now`), returning `409 Conflict` on duplicate submissions.
- **Receiver Idempotency**: Every outbound webhook includes `X-Webhook-Event-Id` so downstream consumers can safely deduplicate retries.

### B. SQS 900-Second `DelaySeconds` Cap
- **Constraint**: AWS SQS limits per-message `DelaySeconds` to `900` seconds (15 minutes).
- **Mitigation**: `SqsWebhookQueueAdapter` clamps `delaySeconds` to `[0, 900]`. For longer backoff schedules in production, a scheduled database poller (e.g., PostgreSQL `next_attempt_at` index) can re-enqueue events once their delay window approaches `< 15m`.

### C. Local vs. Distributed Rate Limiting & Circuit Breaking
- **Current Design**: `TokenBucketRateLimiter` and `CircuitBreaker` maintain per-endpoint state in local JVM memory (`ConcurrentHashMap`), synchronized per-bucket/per-circuit.
- **Trade-Off**: Zero network latency on the hot delivery path, at the cost of per-node (rather than global) limits when horizontally scaled.
- **Scaling Path**: Route `endpointId`s to specific worker instances using **Consistent Hashing** (so all events for an endpoint hit the same node's in-memory state), or back the token bucket with Redis Lua scripts for strict global limits.

### D. Dual Persistence Strategy (PostgreSQL + DynamoDB)
- **PostgreSQL (`PostgresWebhookRepositoryAdapter`)**: Ideal for relational queries (filtering `DEAD_LETTER` events for `POST /api/v1/dlq/replay`, ordered `DeliveryAttempt` audit history).
- **DynamoDB (`DynamoDbIdempotencyStoreAdapter` / `DynamoDbWebhookRepositoryAdapter`)**: Ideal for high-throughput, low-latency conditional writes (`Idempotency-Key` deduplication with TTL).

---

## 4. Failure Modes & Mitigations

| Failure Scenario | System Behavior |
| :--- | :--- |
| **Target returns `5xx` or times out** | `CircuitBreaker` records failure in `SlidingWindowRingBuffer`; event is re-enqueued with full-jitter exponential backoff (`RETRY_SCHEDULED`). |
| **Target stays down past failure-rate threshold** | Circuit trips `OPEN`; subsequent events skip HTTP calls and are rescheduled until `openDuration` elapses, then probed in `HALF_OPEN`. |
| **Target exhausts `maxAttempts`** | Event is marked `DEAD_LETTER` and routed to SQS DLQ; operators can replay via `POST /api/v1/dlq/replay`. |
| **Single tenant floods queue** | `DeficitRoundRobinScheduler` interleaves batches fairly across active tenants; `TokenBucketRateLimiter` throttles only the noisy endpoint. |
| **Producer retries `POST /dispatch`** | `IdempotencyStorePort` rejects duplicate `Idempotency-Key` within 24h TTL (`409 Conflict`). |
