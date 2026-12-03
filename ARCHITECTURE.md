# Architecture, Guarantees & Design Trade-Offs

## 1. System Overview

`distributed-webhook-engine` is a fault-tolerant, multi-tenant webhook delivery system built on **Hexagonal Architecture (Ports & Adapters)**. The core engine (`WebhookDeliveryEngine`) is decoupled from transport, queueing, and persistence so the same pipeline runs in-memory for unit tests or against **PostgreSQL (Flyway + Transactional Outbox) + AWS SQS + DynamoDB** (via LocalStack or AWS).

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
└─────────────────────────────────┘     3. Mark SENT only after SQS accepts
        │
        ▼
┌─────────────────────────────────┐
│ WebhookQueuePort (SQS / Lease)  │ ──► Polls with VisibilityTimeout; ack ONLY after durable outcome
└─────────────────────────────────┘
        │
        ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│ WebhookDeliveryEngine (Bounded Semaphore + Java 21 Virtual Threads)         │
│  1. DeficitRoundRobinScheduler ──► Fair multi-tenant batching               │
│  2. CircuitBreaker (RingBuffer) ─► Sliding-window failure-rate protection   │
│  3. TokenBucketRateLimiter     ──► Per-endpoint RPS & burst protection      │
│  4. SecretEncryptor + HmacSigner ► Decrypt AES-256-GCM secret, sign payload │
│  5. JavaHttpWebhookClient      ──► SSRF check, Redirect.NEVER, 16KB cap     │
│  6. ExponentialBackoffJitter   ──► Retryable (5xx/429/408) vs Permanent 4xx │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 2. Delivery Guarantees & Failure Recovery

- **At-Least-Once Delivery (Not Exactly-Once HTTP)**:
  - Queue messages are **never** deleted on `poll()`. `SqsWebhookQueueAdapter` uses `VisibilityTimeout` (30s) and only calls `acknowledge()` after `deliver()` durably records `DELIVERED`, `RETRY_SCHEDULED`, or `DEAD_LETTER`.
  - If a worker crashes *after* receiving a 2xx HTTP response from the customer server but *before* persisting `DELIVERED`, SQS redelivers the message after visibility expiry. Receivers must deduplicate using `X-Webhook-Event-Id`.
- **No Terminal-State Regression**:
  - `WebhookRepositoryPort.transitionEventState(expected, next)` uses optimistic locking (`version = ? AND status NOT IN ('DELIVERED', 'DEAD_LETTER')`) in both PostgreSQL and DynamoDB so stale or duplicate messages cannot overwrite terminal states.
- **Retry Classification**:
  - **Retryable**: Network errors (`statusCode == 0`), `408`, `429`, and `5xx`.
  - **Permanent**: Other `4xx` (`400`, `401`, `403`, `404`, `422`) bypass retries and transition directly to `DEAD_LETTER`.

---

## 3. Security Controls & Limitations

- **Authentication & Tenant Isolation**: `ApiKeyAuthFilter` authenticates `X-Api-Key`, derives `tenantId` server-side (ignoring client-supplied `tenantId`), and enforces ownership across all read, dispatch, attempt-history, and DLQ replay endpoints (`401` / `403`).
- **Secret Protection**: Signing secrets are encrypted at rest with **AES-256-GCM** (`SecretEncryptor`) and omitted from API responses (`EndpointResponse`).
- **SSRF Defense**: `UrlValidator` enforces `http`/`https`, blocks loopback, private (`10/8`, `172.16/12`, `192.168/16`, `fc00::/7`), link-local, and cloud metadata (`169.254.169.254`) IPs both at registration and pre-flight before HTTP `POST`, with `HttpClient.Redirect.NEVER`.
  - *Limitation*: `webhook.security.allow-private-targets=true` is enabled only in `application-docker.yml` for local testing. In production, pair `UrlValidator` with network-level egress firewall rules to close TOCTOU DNS-rebinding windows.

---

## 4. Architecture Decision Records (ADRs)

### ADR-1: Transactional Outbox (`FOR UPDATE SKIP LOCKED`) over Direct Dual-Write
- **Decision**: Persist events and outbox records together in PostgreSQL (`V1__init.sql`), then publish asynchronously via `OutboxPublisher` using `FOR UPDATE SKIP LOCKED` leases.
- **Why**: Direct dual-write (save DB -> enqueue SQS) can strand events if SQS is unreachable or the process crashes between writes.
- **Trade-Off**: Adds ~100ms polling latency on ingestion, which is acceptable for async webhook delivery.

### ADR-2: Deferred Queue Acknowledgement
- **Decision**: Return `QueueMessage(receiptHandle, event)` from `poll()` and delete from SQS only after `deliver()` completes.
- **Why**: Deleting immediately on `poll()` loses in-flight events if a worker crashes or is killed.

### ADR-3: Bounded Virtual-Thread Concurrency + Process-Local Resilience State
- **Decision**: Execute delivery batches concurrently on Java 21 virtual threads bounded by a `Semaphore(32)` and scheduler backlog cap (`200`).
- **Limitation**: `DeficitRoundRobinScheduler`, `TokenBucketRateLimiter`, and `CircuitBreaker` hold state in **process-local** memory. In a multi-instance deployment, limits and fairness apply per worker instance unless fronted by consistent-hashed routing or Redis-backed coordination.
