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
│ WebhookDeliveryEngine (Bounded Semaphore + Adaptive TCP Vegas + VThreads)   │
│  1. DeficitRoundRobinScheduler ──► Fair multi-tenant batching               │
│  2. CircuitBreaker (SIEVE/Ring) ─► Sliding-window failure-rate protection   │
│  3. RateLimiter (GCRA Redis/CAS) ► Global per-endpoint RPS + batch leasing  │
│  4. AdaptiveEndpointController ──► TCP Vegas concurrency + 429 AIMD pacing  │
│  5. SecretEncryptor + HmacSigner ► Cached KeySpec + streaming HMAC-SHA256   │
│  6. JavaHttpWebhookClientAdapter ► DNS pinning, HashedTimingWheel deadline, │
│                                    chunked 2xx keep-alive drain abort       │
│  7. ExponentialBackoffJitter   ──► Retryable (5xx/429/408) vs Permanent 4xx │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 2. Delivery Guarantees & Failure Recovery

- **At-Least-Once Delivery (Not Exactly-Once HTTP)**:
  - Queue messages are **never** deleted on `poll()`. `SqsWebhookQueueAdapter` uses `VisibilityTimeout` (30s), multi-page polling, batched `acknowledgeBatch()` deletes only after `deliver()` durably records `DELIVERED`, `RETRY_SCHEDULED`, or `DEAD_LETTER`, and optional AWS SQS Fair Queues (`webhook.aws.sqs.fair-queue-enabled=false` by default for LocalStack `3.8` compatibility; when `true`, sets `MessageGroupId = tenantId` resolved via the PostgreSQL outbox join to `webhook_events` / `webhook_endpoints`, falling back to `endpointId`, on main-queue sends only, never DLQ).
  - `WebhookDeliveryEngine.pollAndDeliver()` runs a continuous capacity-aware dispatch loop (`poll-interval-ms: 25`, SQS long-polling `1s` only when idle) with a bounded per-endpoint local overflow buffer (`16/endpoint`, `64` total, `5 s` max dwell), acquiring endpoint concurrency slots *before* reading `webhook_events` from PostgreSQL and flushing remaining buffered items on shutdown.
  - When a delivery is rate-limited, circuit-open, premature, or overflows local buffer caps, `WebhookDeliveryEngine` batches SQS `ChangeMessageVisibilityBatch` reschedules (deduplicated keeping max clamped delay, up to 10 per call) instead of writing a new DB transaction/outbox row. Rate-limited endpoints advance a per-endpoint **virtual pacing horizon** (`1–20 s`, jittered `20–23 s` at cap) and gate local dispatch/buffering by a lock-free pace slot (`tryClaimLocalPaceSlot`) while recently rate-limited (`5 s` window), decaying naturally without wiping already-rescheduled backlog on a single acquisition.
  - If a worker crashes *after* receiving a 2xx HTTP response from the customer server but *before* persisting `DELIVERED`, SQS redelivers the message after visibility expiry. Receivers must deduplicate using `X-Webhook-Event-Id`.
- **Delivery Lease Fencing & No Terminal-State Regression**:
  - `WebhookRepositoryPort.tryClaimForDelivery` acquires a time-bounded delivery lease (derived from configured HTTP timeouts, `>= 30s`) while monotonically incrementing `version`. Subsequent state transitions (`transitionWithAttempt` / `transitionAndOutbox`) atomically commit event state, `DeliveryAttempt` audit rows, and outbox rows in a single PostgreSQL transaction, rejecting expired workers with stale fencing versions.
  - `OutboxPublisher` fences outbox claims with a per-claim `lease_token` (`V4__outbox_lease_token.sql`), forwards raw JSON directly via UTF-8 byte-budgeted `SendMessageBatch` (with split fallback on `BatchRequestTooLongException`), retries transient SQS `4xx` errors (`KmsThrottled`, `RequestThrottled`), batches `markSentBatch` updates, and drains up to 10 rounds of 50 rows per tick.
  - `EventReconciler` periodically sweeps overdue `PENDING` / `RETRY_SCHEDULED` events (`V7__reconciliation_index.sql`) that have no active delivery lease and no `PENDING` / `FAILED` outbox row, dead-lettering expired events past `maxEventAge` and atomically bumping `version` + appending a `MAIN` outbox row for stranded events (`webhook.reconciler.reenqueued` / `webhook.reconciler.dead_letter`).
- **Retry Classification**:
  - **Retryable**: Network errors (`statusCode == 0`), `408`, `429`, and `5xx`. Sub-second non-zero backoff delays round up to `>= 1s` for SQS delivery; `OPEN` circuits reschedule using the circuit's `openDuration`.
  - **Permanent**: Other `4xx` (`400`, `401`, `403`, `404`, `422`) bypass retries and transition directly to `DEAD_LETTER`.

---

## 3. Security Controls & Limitations

- **Authentication & Tenant Isolation**: `ApiKeyAuthFilter` authenticates `X-Api-Key` via `O(1)` random-peppered HMAC-SHA256 index lookup followed by constant-time equality verification (`MessageDigest.isEqual`), derives `tenantId` server-side (ignoring client-supplied `tenantId`), and enforces ownership across all endpoint, dispatch, attempt-history, DLQ replay, and outbox endpoints (`401` / `403` / `404`). Internal Actuator/Prometheus endpoints are isolated on dedicated management port `8081`.
- **Secret Protection**: Signing secrets are encrypted at rest with **AES-256-GCM** (`SecretEncryptor` with thread-local `Cipher` cleanup on error) and omitted from API responses (`EndpointResponse`). Decrypted `SecretKeySpec` instances are lazily cached inside the 30s SIEVE endpoint cache after successful delivery-side decryption; updates broadcast invalidations across instances via Redis Pub/Sub (`webhook:endpoint:invalidate`) when Redis is enabled. The `prod` profile fails fast on startup if default encryption or API keys are unchanged.
- **SSRF Defense**: `UrlValidator` enforces `http`/`https`, rejects `userInfo` credentials, and blocks loopback, private, link-local, cloud metadata (`169.254.169.254`), reserved/TEST-NET IPv4, and IPv6 transition ranges (IPv4-mapped, NAT64, 6to4, Teredo). `JavaHttpWebhookClientAdapter` enforces IP validation at connect time via an Apache HttpClient 5 `DnsResolver` (closing TOCTOU DNS-rebinding windows for both HTTP and HTTPS), disables redirects, schedules `O(1)` wall-clock aborts on a `HashedTimingWheel`, drains normal chunked `2xx` bodies for keep-alive reuse (bounded by 4 KiB / 150 ms), and aborts non-2xx responses exceeding the 16 KiB cap.
  - *Note*: `webhook.security.allow-private-targets=true` is enabled only in `application-docker.yml` for local testing.

---

## 4. Architecture Decision Records (ADRs)

### ADR-1: Transactional Outbox (`FOR UPDATE SKIP LOCKED`) over Direct Dual-Write
- **Decision**: Persist events, delivery attempts, and outbox records atomically in PostgreSQL (`V1`–`V7` Flyway migrations, including a partial covering index on pending outbox rows, a `tenant_id` index on endpoints, and a partial expression index for overdue event reconciliation), collapse idempotency checks into a single atomic upsert (with canonicalized header-inclusive SHA-256 fingerprints), publish asynchronously via batched `OutboxPublisher` (`SendMessageBatch` + `markSentBatch` + `lease_token` fencing), reconcile stranded non-terminal events via `EventReconciler`, and prune old `SENT` outbox and expired idempotency rows on a schedule.
- **Why**: Direct dual-write (save DB -> enqueue SQS) can strand events if SQS is unreachable or the process crashes between writes; queue retention expiry or SQS redrive can also strand events after `SENT`.
- **Trade-Off**: Adds ~100ms polling latency on idle ingestion, which is acceptable for async webhook delivery.

### ADR-2: Deferred Queue Acknowledgement
- **Decision**: Return `QueueMessage(receiptHandle, event)` from `poll()` and flush deletes via `acknowledgeBatch()` only after `deliver()` completes.
- **Why**: Deleting immediately on `poll()` loses in-flight events if a worker crashes or is killed.

### ADR-3: Non-Blocking Virtual-Thread Concurrency, GCRA & Process-Local Resilience State
- **Decision**: Dispatch delivery batches non-blockingly onto a managed Java 21 virtual-thread executor bounded by `Semaphore(32)` and per-endpoint TCP Vegas adaptive concurrency (`AdaptiveEndpointController`, `2–16`, EWMA RTT smoothing `alpha = 0.2`, toggleable via `webhook.engine.adaptive-concurrency-enabled`), with explicit E2E latency SLO histogram buckets (`50 ms`–`600 s`), SIEVE-bounded caches (`SieveCache`), lock-free GCRA rate limiters (single-key Redis Lua with `500ms` timeout, optional batch token leasing via `webhook.redis.rate-limit-lease-batch-size`, conservatively scaled local fallback via `webhook.redis.fallback-rate-divisor`, and `webhook.ratelimit.redis.fallback` metric), and a multi-threaded Spring scheduling pool (`pool.size=4`).
- **Limitation**: `DeficitRoundRobinScheduler`, `CircuitBreaker`, `AdaptiveEndpointController`, the local overflow dispatch buffer, and the per-endpoint virtual pacing horizon / local pace state (`rateBackoffs`) hold state in **process-local** memory (as does `TokenBucketRateLimiter` when `webhook.redis.enabled=false`). With `webhook.redis.enabled=true`, `RedisTokenBucketRateLimiter` shares per-endpoint rate limits across instances (failing open to scaled local buckets during Redis outages) and `RedisEndpointCacheInvalidator` broadcasts endpoint updates via Pub/Sub, while scheduling fairness, adaptive concurrency, pacing hints, and circuit-breaker state remain per worker instance (with opt-in tenant-keyed broker-level fairness via `webhook.aws.sqs.fair-queue-enabled=true` on AWS Standard SQS).
