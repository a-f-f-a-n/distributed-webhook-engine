# Architecture, Guarantees & Design Trade-Offs

## 1. System Overview

`distributed-webhook-engine` is a fault-tolerant, multi-tenant webhook delivery system built on **Hexagonal Architecture (Ports & Adapters)**. The core engine (`WebhookDeliveryEngine`) is decoupled from transport, queueing, and persistence so the same pipeline runs with in-memory test doubles for fast unit tests or against **PostgreSQL (Flyway + Transactional Outbox) + AWS SQS + Redis** (via LocalStack or AWS).

```text
POST /api/v1/webhooks/dispatch (X-Api-Key, Idempotency-Key)
        │
        ▼
┌─────────────────────────────────┐
│ ApiKeyAuthFilter                │ ──► Validates X-Api-Key, derives tenantId, enforces API rate limit
└─────────────────────────────────┘
        │
        ▼
┌─────────────────────────────────┐     tryAcquire(tenant, key, SHA256(req))
│ WebhookController               │ ──────────────────────────────────────────► IdempotencyStorePort
└─────────────────────────────────┘                                             (ACQUIRED / REPLAY / CONFLICT)
        │
        ▼
┌─────────────────────────────────┐     1. Save WebhookEvent + OutboxEntry
│ OutboxPort + OutboxPublisher    │ ──► 2. Claim via FOR UPDATE SKIP LOCKED
└─────────────────────────────────┘     3. Mark SENT only after SQS accepts (isolates poison rows)
        │
        ▼
┌─────────────────────────────────┐
│ WebhookQueuePort (SQS / Lease)  │ ──► Polls with VisibilityTimeout; ack ONLY after durable outcome
└─────────────────────────────────┘
        │
        ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│ WebhookDeliveryEngine (Bounded Semaphore + Per-Endpoint Cap + VThreads)     │
│  1. DeficitRoundRobinScheduler ──► Fair multi-tenant batching               │
│  2. CircuitBreaker (RingBuffer) ─► Sliding-window failure-rate protection   │
│  3. RateLimiter (Redis / Local) ─► Global per-endpoint RPS & burst control  │
│  4. SecretEncryptor + HmacSigner ► Decrypt AES-256-GCM secret, sign payload │
│  5. JavaHttpWebhookClientAdapter ─► Apache HttpClient 5 connect-time DNS    │
│                                    pinning, wall-clock deadline, 2xx abort  │
│  6. ExponentialBackoffJitter   ──► Retryable (5xx/429/408) vs Permanent 4xx │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 2. Delivery Guarantees & Failure Recovery

- **At-Least-Once Delivery (Not Exactly-Once HTTP)**:
  - Queue messages are **never** deleted on `poll()`. `SqsWebhookQueueAdapter` uses `VisibilityTimeout` (30s) and only calls `acknowledge()` after `deliver()` durably records `DELIVERED`, `RETRY_SCHEDULED`, or `DEAD_LETTER`.
  - If a worker crashes *after* receiving a 2xx HTTP response from the customer server but *before* persisting `DELIVERED`, SQS redelivers the message after visibility expiry. Receivers must deduplicate using `X-Webhook-Event-Id`.
- **Delivery Lease Fencing & No Terminal-State Regression**:
  - `WebhookRepositoryPort.tryClaimForDelivery` acquires a time-bounded delivery lease (derived from configured HTTP timeouts, `>= 30s`) while monotonically incrementing `version`. Subsequent state transitions (`transitionWithAttempt` / `transitionAndOutbox`) atomically commit event state, `DeliveryAttempt` audit rows, and outbox rows in a single PostgreSQL transaction, rejecting expired workers with stale fencing versions.
  - `OutboxPublisher` fences outbox claims with a per-claim `lease_token` (`V4__outbox_lease_token.sql`) so stale publishers cannot overwrite a reclaimed row.
- **Retry Classification**:
  - **Retryable**: Network errors (`statusCode == 0`), `408`, `429`, and `5xx`. Sub-second non-zero backoff delays round up to `>= 1s` for SQS delivery; `OPEN` circuits reschedule using the circuit's `openDuration`.
  - **Permanent**: Other `4xx` (`400`, `401`, `403`, `404`, `422`) bypass retries and transition directly to `DEAD_LETTER`.

---

## 3. Security Controls & Limitations

- **Authentication & Tenant Isolation**: `ApiKeyAuthFilter` authenticates `X-Api-Key` using constant-time comparison (`MessageDigest.isEqual`), derives `tenantId` server-side (ignoring client-supplied `tenantId`), and enforces ownership across all endpoint, dispatch, attempt-history, DLQ replay, and outbox endpoints (`401` / `403` / `404`). Internal Actuator/Prometheus endpoints are isolated on dedicated management port `8081`.
- **Secret Protection**: Signing secrets are encrypted at rest with **AES-256-GCM** (`SecretEncryptor`) and omitted from API responses (`EndpointResponse`). The `prod` profile fails fast on startup if default encryption or API keys are unchanged.
- **SSRF Defense**: `UrlValidator` enforces `http`/`https`, rejects `userInfo` credentials, and blocks loopback, private, link-local, cloud metadata (`169.254.169.254`), reserved/TEST-NET IPv4, and IPv6 transition ranges (IPv4-mapped, NAT64, 6to4, Teredo). `JavaHttpWebhookClientAdapter` enforces IP validation at connect time via an Apache HttpClient 5 `DnsResolver` (closing TOCTOU DNS-rebinding windows for both HTTP and HTTPS), disables redirects, and aborts connections exceeding the 16 KiB response cap.
  - *Note*: `webhook.security.allow-private-targets=true` is enabled only in `application-docker.yml` for local testing.

---

## 4. Architecture Decision Records (ADRs)

### ADR-1: Transactional Outbox (`FOR UPDATE SKIP LOCKED`) over Direct Dual-Write
- **Decision**: Persist events, delivery attempts, and outbox records atomically in PostgreSQL (`V1`–`V5` Flyway migrations), publish asynchronously via `OutboxPublisher` using `FOR UPDATE SKIP LOCKED` + `lease_token` fencing, and prune old `SENT` outbox and expired idempotency rows on a schedule.
- **Why**: Direct dual-write (save DB -> enqueue SQS) can strand events if SQS is unreachable or the process crashes between writes.
- **Trade-Off**: Adds ~100ms polling latency on ingestion, which is acceptable for async webhook delivery.

### ADR-2: Deferred Queue Acknowledgement
- **Decision**: Return `QueueMessage(receiptHandle, event)` from `poll()` and delete from SQS only after `deliver()` completes.
- **Why**: Deleting immediately on `poll()` loses in-flight events if a worker crashes or is killed.

### ADR-3: Non-Blocking Virtual-Thread Concurrency + Process-Local Resilience State
- **Decision**: Dispatch delivery batches non-blockingly onto a managed Java 21 virtual-thread executor bounded by `Semaphore(32)`, with a multi-threaded Spring scheduling pool (`pool.size=4`) separating SQS polling, outbox publishing, and retention cleanup.
- **Limitation**: `DeficitRoundRobinScheduler` and `CircuitBreaker` hold state in **process-local** memory (as does `TokenBucketRateLimiter` when `webhook.redis.enabled=false`). With `webhook.redis.enabled=true`, `RedisTokenBucketRateLimiter` shares per-endpoint rate limits across instances, while scheduling fairness and circuit-breaker state remain per worker instance.
