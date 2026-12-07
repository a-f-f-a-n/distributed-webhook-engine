package com.webhook.engine.service;

import com.webhook.engine.adapter.memory.InMemoryIdempotencyStoreAdapter;
import com.webhook.engine.domain.DeliveryAttempt;
import com.webhook.engine.domain.DeliveryResult;
import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEndpoint;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.IdempotencyStorePort;
import com.webhook.engine.port.OutboxPort;
import com.webhook.engine.port.WebhookHttpClientPort;
import com.webhook.engine.port.WebhookHttpClientPort.HttpResponse;
import com.webhook.engine.port.WebhookQueuePort;
import com.webhook.engine.port.WebhookQueuePort.QueueMessage;
import com.webhook.engine.port.WebhookRepositoryPort;
import com.webhook.engine.resilience.CircuitBreaker;
import com.webhook.engine.resilience.DeficitRoundRobinScheduler;
import com.webhook.engine.resilience.ExponentialBackoffJitter;
import com.webhook.engine.resilience.TokenBucketRateLimiter;
import com.webhook.engine.security.HmacSigner;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

public class WebhookDeliveryEngine implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(WebhookDeliveryEngine.class);

    public static final String HEADER_SIGNATURE = "X-Webhook-Signature";
    public static final String HEADER_EVENT_ID = "X-Webhook-Event-Id";
    public static final String HEADER_EVENT_TYPE = "X-Webhook-Event-Type";
    public static final String HEADER_TIMESTAMP = "X-Webhook-Timestamp";
    private static final Duration IDEMPOTENCY_TTL = Duration.ofHours(24);
    private static final Duration ENDPOINT_CACHE_TTL = Duration.ofSeconds(30);
    private static final int DEFAULT_MAX_IN_FLIGHT = 32;
    private static final int MAX_IN_FLIGHT_PER_ENDPOINT = 8;
    private static final int MAX_ENDPOINT_CACHE_SIZE = 10_000;

    private final WebhookRepositoryPort repository;
    private final WebhookQueuePort queue;
    private final WebhookHttpClientPort httpClient;
    private final HmacSigner hmacSigner;
    private final TokenBucketRateLimiter rateLimiter;
    private final CircuitBreaker circuitBreaker;
    private final ExponentialBackoffJitter backoff;
    private final DeficitRoundRobinScheduler<QueueMessage> scheduler;
    private final IdempotencyStorePort idempotencyStore;
    private final Semaphore inFlightSemaphore;
    private final java.util.concurrent.ConcurrentHashMap<String, java.util.concurrent.atomic.AtomicInteger> inFlightPerEndpoint =
            new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.concurrent.ExecutorService deliveryExecutor =
            java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor();
    private final OutboxPort outbox;
    private final com.webhook.engine.security.SecretEncryptor secretEncryptor;
    private static final Duration DEFAULT_DELIVERY_LEASE = Duration.ofSeconds(30);
    private static final Duration DEFAULT_MAX_EVENT_AGE = Duration.ofHours(24);

    private final int maxAttempts;
    private final Duration deliveryLeaseDuration;
    private final Duration maxEventAge;
    private final Clock clock;
    private final java.util.concurrent.ConcurrentMap<String, CachedEndpoint> endpointCache =
            new java.util.concurrent.ConcurrentHashMap<>();

    private record CachedEndpoint(WebhookEndpoint endpoint, Instant expiresAt) {}

    private final Counter successCounter;
    private final Counter failureCounter;
    private final Counter dlqCounter;
    private final Counter rateLimitedCounter;
    private final Counter circuitOpenCounter;
    private final Timer deliveryTimer;

    public WebhookDeliveryEngine(
            WebhookRepositoryPort repository,
            WebhookQueuePort queue,
            WebhookHttpClientPort httpClient,
            HmacSigner hmacSigner,
            TokenBucketRateLimiter rateLimiter,
            CircuitBreaker circuitBreaker,
            ExponentialBackoffJitter backoff,
            int maxAttempts,
            Clock clock) {
        this(repository, queue, httpClient, hmacSigner, rateLimiter, circuitBreaker, backoff,
                new DeficitRoundRobinScheduler<>(), new InMemoryIdempotencyStoreAdapter(clock),
                null, null, new SimpleMeterRegistry(), maxAttempts, DEFAULT_MAX_IN_FLIGHT, DEFAULT_DELIVERY_LEASE, clock);
    }

    public WebhookDeliveryEngine(
            WebhookRepositoryPort repository,
            WebhookQueuePort queue,
            WebhookHttpClientPort httpClient,
            HmacSigner hmacSigner,
            TokenBucketRateLimiter rateLimiter,
            CircuitBreaker circuitBreaker,
            ExponentialBackoffJitter backoff,
            DeficitRoundRobinScheduler<QueueMessage> scheduler,
            IdempotencyStorePort idempotencyStore,
            MeterRegistry meterRegistry,
            int maxAttempts,
            Clock clock) {
        this(repository, queue, httpClient, hmacSigner, rateLimiter, circuitBreaker, backoff,
                scheduler, idempotencyStore, null, null, meterRegistry, maxAttempts, DEFAULT_MAX_IN_FLIGHT, DEFAULT_DELIVERY_LEASE, clock);
    }

    public WebhookDeliveryEngine(
            WebhookRepositoryPort repository,
            WebhookQueuePort queue,
            WebhookHttpClientPort httpClient,
            HmacSigner hmacSigner,
            TokenBucketRateLimiter rateLimiter,
            CircuitBreaker circuitBreaker,
            ExponentialBackoffJitter backoff,
            DeficitRoundRobinScheduler<QueueMessage> scheduler,
            IdempotencyStorePort idempotencyStore,
            OutboxPort outbox,
            com.webhook.engine.security.SecretEncryptor secretEncryptor,
            MeterRegistry meterRegistry,
            int maxAttempts,
            int maxInFlightDeliveries,
            Clock clock) {
        this(repository, queue, httpClient, hmacSigner, rateLimiter, circuitBreaker, backoff,
                scheduler, idempotencyStore, outbox, secretEncryptor, meterRegistry,
                maxAttempts, maxInFlightDeliveries, DEFAULT_DELIVERY_LEASE, clock);
    }

    public WebhookDeliveryEngine(
            WebhookRepositoryPort repository,
            WebhookQueuePort queue,
            WebhookHttpClientPort httpClient,
            HmacSigner hmacSigner,
            TokenBucketRateLimiter rateLimiter,
            CircuitBreaker circuitBreaker,
            ExponentialBackoffJitter backoff,
            DeficitRoundRobinScheduler<QueueMessage> scheduler,
            IdempotencyStorePort idempotencyStore,
            OutboxPort outbox,
            com.webhook.engine.security.SecretEncryptor secretEncryptor,
            MeterRegistry meterRegistry,
            int maxAttempts,
            int maxInFlightDeliveries,
            Duration deliveryLeaseDuration,
            Clock clock) {
        this(repository, queue, httpClient, hmacSigner, rateLimiter, circuitBreaker, backoff,
                scheduler, idempotencyStore, outbox, secretEncryptor, meterRegistry,
                maxAttempts, maxInFlightDeliveries, deliveryLeaseDuration, DEFAULT_MAX_EVENT_AGE, clock);
    }

    public WebhookDeliveryEngine(
            WebhookRepositoryPort repository,
            WebhookQueuePort queue,
            WebhookHttpClientPort httpClient,
            HmacSigner hmacSigner,
            TokenBucketRateLimiter rateLimiter,
            CircuitBreaker circuitBreaker,
            ExponentialBackoffJitter backoff,
            DeficitRoundRobinScheduler<QueueMessage> scheduler,
            IdempotencyStorePort idempotencyStore,
            OutboxPort outbox,
            com.webhook.engine.security.SecretEncryptor secretEncryptor,
            MeterRegistry meterRegistry,
            int maxAttempts,
            int maxInFlightDeliveries,
            Duration deliveryLeaseDuration,
            Duration maxEventAge,
            Clock clock) {
        this.repository = Objects.requireNonNull(repository);
        this.queue = Objects.requireNonNull(queue);
        this.httpClient = Objects.requireNonNull(httpClient);
        this.hmacSigner = Objects.requireNonNull(hmacSigner);
        this.rateLimiter = Objects.requireNonNull(rateLimiter);
        this.circuitBreaker = Objects.requireNonNull(circuitBreaker);
        this.backoff = Objects.requireNonNull(backoff);
        this.scheduler = Objects.requireNonNull(scheduler);
        this.idempotencyStore = Objects.requireNonNull(idempotencyStore);
        this.outbox = outbox;
        this.secretEncryptor = secretEncryptor;
        if (maxAttempts <= 0) {
            throw new IllegalArgumentException("maxAttempts must be > 0");
        }
        if (maxInFlightDeliveries <= 0) {
            throw new IllegalArgumentException("maxInFlightDeliveries must be > 0");
        }
        Objects.requireNonNull(deliveryLeaseDuration, "deliveryLeaseDuration must not be null");
        if (deliveryLeaseDuration.isNegative() || deliveryLeaseDuration.isZero()) {
            throw new IllegalArgumentException("deliveryLeaseDuration must be > 0");
        }
        Objects.requireNonNull(maxEventAge, "maxEventAge must not be null");
        if (maxEventAge.isNegative() || maxEventAge.isZero()) {
            throw new IllegalArgumentException("maxEventAge must be > 0");
        }
        this.inFlightSemaphore = new Semaphore(maxInFlightDeliveries);
        this.maxAttempts = maxAttempts;
        this.deliveryLeaseDuration = deliveryLeaseDuration;
        this.maxEventAge = maxEventAge;
        this.clock = Objects.requireNonNull(clock);

        Objects.requireNonNull(meterRegistry);
        this.successCounter = meterRegistry.counter("webhook.delivery.success");
        this.failureCounter = meterRegistry.counter("webhook.delivery.failure");
        this.dlqCounter = meterRegistry.counter("webhook.delivery.dlq");
        this.rateLimitedCounter = meterRegistry.counter("webhook.delivery.rate_limited");
        this.circuitOpenCounter = meterRegistry.counter("webhook.delivery.circuit_open");
        this.deliveryTimer = Timer.builder("webhook.delivery.latency")
                .publishPercentileHistogram()
                .register(meterRegistry);
        Gauge.builder("webhook.delivery.in_flight", this.inFlightSemaphore,
                sem -> maxInFlightDeliveries - sem.availablePermits())
                .register(meterRegistry);
    }

    public WebhookEvent submit(WebhookEvent event) {
        return submit(event, null);
    }

    public WebhookEvent submit(WebhookEvent event, String idempotencyKey) {
        WebhookEndpoint endpoint = resolveEndpoint(event.endpointId())
                .orElseThrow(() -> new IllegalArgumentException("Unknown endpoint: " + event.endpointId()));
        String fingerprint = (idempotencyKey != null && !idempotencyKey.isBlank())
                ? computeFingerprint(event.endpointId(), event.eventType(), event.payload())
                : "";
        IdempotencyStorePort.AcquireResult result = repository.ingestAtomically(
                event, endpoint.tenantId(), idempotencyKey, fingerprint, IDEMPOTENCY_TTL, idempotencyStore, outbox);
        if (result.outcome() == IdempotencyStorePort.Outcome.CONFLICT) {
            throw new DuplicateEventException(idempotencyKey);
        }
        if (result.outcome() == IdempotencyStorePort.Outcome.REPLAY) {
            return repository.findEventById(result.existingEventId()).orElse(event);
        }
        if (outbox == null) {
            queue.enqueue(event);
        }
        return event;
    }

    public int replayDeadLetters(String endpointIdFilter) {
        return replayDeadLettersForTenant(null, endpointIdFilter);
    }

    private static final int MAX_DLQ_REPLAY_BATCH = 500;

    public int replayDeadLettersForTenant(String tenantId, String endpointIdFilter) {
        List<WebhookEvent> deadLetters = repository.findDeadLettersForTenant(
                tenantId, endpointIdFilter, MAX_DLQ_REPLAY_BATCH);
        int replayed = 0;
        for (WebhookEvent dead : deadLetters) {
            WebhookEvent reset = dead.withReplay(clock.instant());
            if (repository.transitionAndOutbox(dead, reset, OutboxPort.Destination.MAIN, 0, outbox)) {
                if (outbox == null) {
                    queue.enqueue(reset);
                }
                replayed++;
            }
        }
        return replayed;
    }

    @Scheduled(fixedDelayString = "${webhook.engine.poll-interval-ms:200}")
    public void pollAndDeliver() {
        int availablePermits = inFlightSemaphore.availablePermits();
        if (availablePermits <= 0) {
            return;
        }
        int batchLimit = Math.min(20, availablePermits);
        List<QueueMessage> polled = queue.poll(batchLimit);
        for (QueueMessage msg : polled) {
            String tenantKey = resolveEndpoint(msg.event().endpointId())
                    .map(WebhookEndpoint::tenantId)
                    .orElse(msg.event().endpointId());
            scheduler.enqueue(tenantKey, msg);
        }
        List<QueueMessage> fairBatch = scheduler.pollBatch(batchLimit);
        if (fairBatch.isEmpty()) {
            return;
        }
        for (QueueMessage msg : fairBatch) {
            if (!inFlightSemaphore.tryAcquire()) {
                // Leave unacknowledged in SQS rather than holding in local scheduler memory
                continue;
            }
            try {
                deliveryExecutor.submit(() -> {
                    try {
                        DeliveryResult result = deliver(msg.event());
                        if (result.shouldAcknowledge()) {
                            queue.acknowledge(msg.receiptHandle());
                        }
                    } catch (RuntimeException ex) {
                        log.error("Unexpected failure delivering event {}; leaving unacknowledged for recovery",
                                msg.event().eventId(), ex);
                    } finally {
                        inFlightSemaphore.release();
                    }
                });
            } catch (java.util.concurrent.RejectedExecutionException ex) {
                inFlightSemaphore.release();
            }
        }
    }

    @jakarta.annotation.PreDestroy
    @Override
    public void close() {
        deliveryExecutor.shutdown();
        try {
            if (!deliveryExecutor.awaitTermination(10, TimeUnit.SECONDS)) {
                deliveryExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            deliveryExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    public DeliveryResult deliver(WebhookEvent incoming) {
        WebhookEvent current = repository.findEventById(incoming.eventId()).orElse(incoming);
        if (current.status() == DeliveryStatus.DELIVERED || current.status() == DeliveryStatus.DEAD_LETTER) {
            log.debug("Skipping stale message for terminal event {} (status={})", current.eventId(), current.status());
            return current.status() == DeliveryStatus.DELIVERED
                    ? DeliveryResult.success(200)
                    : DeliveryResult.deadLettered(0, current.lastError());
        }
        Instant now = clock.instant();
        if (incoming.replayGeneration() < current.replayGeneration() || incoming.attemptCount() < current.attemptCount()) {
            log.debug("Skipping stale message for event {} (incoming gen/attempt={}/{} < current {}/{})",
                    current.eventId(), incoming.replayGeneration(), incoming.attemptCount(),
                    current.replayGeneration(), current.attemptCount());
            return DeliveryResult.retryScheduled(0, "Stale message ignored");
        }

        if (current.nextAttemptAt() != null && current.nextAttemptAt().isAfter(now)) {
            return DeliveryResult.deferred("Not yet due for retry");
        }

        java.util.concurrent.atomic.AtomicInteger endpointInFlight =
                inFlightPerEndpoint.computeIfAbsent(current.endpointId(), k -> new java.util.concurrent.atomic.AtomicInteger(0));
        if (endpointInFlight.incrementAndGet() > MAX_IN_FLIGHT_PER_ENDPOINT) {
            endpointInFlight.decrementAndGet();
            log.debug("Endpoint {} reached per-endpoint concurrency limit ({}); deferring event {}",
                    current.endpointId(), MAX_IN_FLIGHT_PER_ENDPOINT, current.eventId());
            return DeliveryResult.deferred("Endpoint concurrency limit reached");
        }
        try {
        WebhookEvent claimed = repository.tryClaimForDelivery(current, now, now.plus(deliveryLeaseDuration)).orElse(null);
        if (claimed == null) {
            log.debug("Event {} already claimed by another worker; leaving unacknowledged for recovery", current.eventId());
            return DeliveryResult.deferred("Delivery already claimed");
        }

        WebhookEndpoint endpoint = resolveEndpoint(claimed.endpointId()).orElse(null);
        if (endpoint == null || !endpoint.enabled()) {
            String reason = endpoint == null ? "Endpoint not found" : "Endpoint disabled";
            WebhookEvent dead = claimed.withDeadLetter(claimed.attemptCount(), reason);
            if (!transitionWithOutbox(claimed, dead, OutboxPort.Destination.DLQ, 0)) {
                log.warn("Stale delivery lease for event {} (version {}); skipping disabled-endpoint DLQ transition",
                        claimed.eventId(), claimed.version());
                return DeliveryResult.deferred("Delivery lease expired");
            }
            dlqCounter.increment();
            return DeliveryResult.deadLettered(0, reason);
        }

        Duration age = Duration.between(claimed.generationStartedAt(), now);
        if (age.compareTo(maxEventAge) >= 0) {
            String reason = "Max event age (" + maxEventAge.toHours() + "h) exceeded";
            WebhookEvent dead = claimed.withDeadLetter(claimed.attemptCount(), reason);
            if (!transitionWithOutbox(claimed, dead, OutboxPort.Destination.DLQ, 0)) {
                log.warn("Stale delivery lease for event {} (version {}); skipping max-age DLQ transition",
                        claimed.eventId(), claimed.version());
                return DeliveryResult.deferred("Delivery lease expired");
            }
            dlqCounter.increment();
            return DeliveryResult.deadLettered(0, reason);
        }

        if (!circuitBreaker.allowRequest(endpoint.id())) {
            circuitOpenCounter.increment();
            return scheduleRetryOrDeadLetter(
                    claimed, 0, "Circuit breaker OPEN for endpoint " + endpoint.id(),
                    false, null, circuitBreaker.getOpenDuration());
        }

        boolean probeCompleted = false;
        try {
            if (!rateLimiter.tryAcquire(endpoint.id(), endpoint.burstCapacity(), endpoint.maxRequestsPerSecond())) {
                rateLimitedCounter.increment();
                long delayMillis = 1000L + java.util.concurrent.ThreadLocalRandom.current().nextLong(500);
                Duration delay = Duration.ofMillis(delayMillis);
                int sqsDelaySeconds = (int) Math.ceil(delayMillis / 1000.0);
                WebhookEvent rescheduled = claimed.withRetry(claimed.attemptCount(), now.plus(delay), "Rate limit exceeded");
                if (!transitionWithOutbox(claimed, rescheduled, OutboxPort.Destination.MAIN, sqsDelaySeconds)) {
                    log.warn("Stale delivery lease for event {} (version {}); skipping rate-limit reschedule",
                            claimed.eventId(), claimed.version());
                    return DeliveryResult.deferred("Delivery lease expired");
                }
                return DeliveryResult.retryScheduled(429, "Rate limit exceeded");
            }

            String signature;
            try {
                String plaintextSecret = secretEncryptor != null
                        ? secretEncryptor.decrypt(endpoint.signingSecret())
                        : endpoint.signingSecret();
                signature = hmacSigner.sign(plaintextSecret, now, claimed.payload());
            } catch (IllegalArgumentException | IllegalStateException e) {
                String reason = "Credential/signing error: " + e.getMessage();
                WebhookEvent dead = claimed.withDeadLetter(claimed.attemptCount(), reason);
                if (!transitionWithOutbox(claimed, dead, OutboxPort.Destination.DLQ, 0)) {
                    log.warn("Stale delivery lease for event {} (version {}); skipping crypto-error DLQ transition",
                            claimed.eventId(), claimed.version());
                    return DeliveryResult.deferred("Delivery lease expired");
                }
                dlqCounter.increment();
                log.error("Moved webhook event {} to DLQ due to credential/signing failure: {}",
                        claimed.eventId(), e.getMessage());
                return DeliveryResult.deadLettered(0, reason);
            }

            Map<String, String> headers = new HashMap<>();
            claimed.headers().forEach((k, v) -> {
                if (k != null && !k.toLowerCase().startsWith("x-webhook-")) {
                    headers.put(k, v);
                }
            });
            headers.put(HEADER_SIGNATURE, signature);
            headers.put(HEADER_EVENT_ID, claimed.eventId());
            headers.put(HEADER_EVENT_TYPE, claimed.eventType());
            headers.put(HEADER_TIMESTAMP, Long.toString(now.getEpochSecond()));

            long startNanos = System.nanoTime();
            HttpResponse response = httpClient.post(endpoint.targetUrl(), claimed.payload(), headers);
            long elapsedNanos = System.nanoTime() - startNanos;
            Duration latency = Duration.ofNanos(elapsedNanos);
            deliveryTimer.record(elapsedNanos, TimeUnit.NANOSECONDS);

            int nextAttemptNumber = claimed.attemptCount() + 1;
            boolean success = response.is2xx();
            String error = success ? null : (response.errorMessage() != null
                    ? response.errorMessage()
                    : "HTTP " + response.statusCode());

            DeliveryAttempt attempt = new DeliveryAttempt(
                    claimed.eventId(),
                    claimed.replayGeneration(),
                    nextAttemptNumber,
                    response.statusCode(),
                    success,
                    error,
                    latency,
                    now
            );

            if (success) {
                WebhookEvent delivered = claimed.withDelivered();
                if (!repository.transitionWithAttempt(claimed, delivered, attempt)) {
                    log.warn("Stale delivery lease for event {} (version {}); skipping delivered transition", claimed.eventId(), claimed.version());
                    return DeliveryResult.deferred("Delivery lease expired");
                }
                successCounter.increment();
                circuitBreaker.recordSuccess(endpoint.id());
                probeCompleted = true;
                log.debug("Delivered webhook event {} to {} on attempt {}", claimed.eventId(), endpoint.targetUrl(), nextAttemptNumber);
                return DeliveryResult.success(response.statusCode());
            }

            if (!isRetryableStatus(response.statusCode())) {
                WebhookEvent dead = claimed.withDeadLetter(nextAttemptNumber, "Permanent failure: " + error);
                if (!transitionWithOutbox(claimed, dead, attempt, OutboxPort.Destination.DLQ, 0)) {
                    log.warn("Stale delivery lease for event {} (version {}); skipping permanent failure transition", claimed.eventId(), claimed.version());
                    return DeliveryResult.deferred("Delivery lease expired");
                }
                failureCounter.increment();
                dlqCounter.increment();
                log.warn("Permanent HTTP {} for event {}; moved directly to DLQ", response.statusCode(), claimed.eventId());
                return DeliveryResult.deadLettered(response.statusCode(), error);
            }

            DeliveryResult retryResult = scheduleRetryOrDeadLetter(claimed, response.statusCode(), error, true, attempt, null);
            if (!"Delivery lease expired".equals(retryResult.errorMessage())) {
                failureCounter.increment();
                circuitBreaker.recordFailure(endpoint.id());
                probeCompleted = true;
            }
            return retryResult;
        } finally {
            if (!probeCompleted) {
                circuitBreaker.releaseProbe(endpoint.id());
            }
        }
        } finally {
            endpointInFlight.decrementAndGet();
        }
    }

    static boolean isRetryableStatus(int statusCode) {
        if (statusCode == 0 || statusCode == 408 || statusCode == 429) {
            return true;
        }
        return statusCode >= 500 && statusCode < 600;
    }

    private DeliveryResult scheduleRetryOrDeadLetter(
            WebhookEvent event,
            int statusCode,
            String error,
            boolean incrementAttempt,
            DeliveryAttempt attempt,
            Duration overrideDelay) {
        int nextAttemptCount = incrementAttempt ? event.attemptCount() + 1 : event.attemptCount();
        if (nextAttemptCount >= maxAttempts) {
            WebhookEvent dead = event.withDeadLetter(nextAttemptCount, error);
            if (!transitionWithOutbox(event, dead, attempt, OutboxPort.Destination.DLQ, 0)) {
                log.warn("Stale delivery lease for event {} (version {}); skipping DLQ transition", event.eventId(), event.version());
                return DeliveryResult.deferred("Delivery lease expired");
            }
            dlqCounter.increment();
            log.warn("Moved webhook event {} to DLQ after {} attempts: {}", event.eventId(), nextAttemptCount, error);
            return DeliveryResult.deadLettered(statusCode, error);
        }

        Duration delay = overrideDelay != null
                ? overrideDelay
                : backoff.nextDelay(nextAttemptCount - 1 < 0 ? 0 : nextAttemptCount - 1);
        int delaySeconds = delay.isZero()
                ? 0
                : (int) Math.min(900L, Math.max(1L, (delay.toMillis() + 999L) / 1000L));
        Instant nextAttemptAt = clock.instant().plus(delay);
        WebhookEvent retryEvent = event.withRetry(nextAttemptCount, nextAttemptAt, error);
        if (!transitionWithOutbox(event, retryEvent, attempt, OutboxPort.Destination.MAIN, delaySeconds)) {
            log.warn("Stale delivery lease for event {} (version {}); skipping retry transition", event.eventId(), event.version());
            return DeliveryResult.deferred("Delivery lease expired");
        }
        log.info("Scheduled retry {} for webhook event {} in {} ms: {}", nextAttemptCount, event.eventId(), delay.toMillis(), error);
        return DeliveryResult.retryScheduled(statusCode, error);
    }

    private boolean transitionWithOutbox(WebhookEvent current, WebhookEvent next, OutboxPort.Destination destination, int delaySeconds) {
        return transitionWithOutbox(current, next, null, destination, delaySeconds);
    }

    private boolean transitionWithOutbox(
            WebhookEvent current,
            WebhookEvent next,
            DeliveryAttempt attempt,
            OutboxPort.Destination destination,
            int delaySeconds) {
        if (!repository.transitionAndOutbox(current, next, attempt, destination, delaySeconds, outbox)) {
            return false;
        }
        if (outbox == null) {
            if (destination == OutboxPort.Destination.DLQ) {
                queue.enqueueDeadLetter(next);
            } else if (delaySeconds > 0) {
                queue.enqueueDelayed(next, Duration.ofSeconds(delaySeconds));
            } else {
                queue.enqueue(next);
            }
        }
        return true;
    }

    static String computeFingerprint(String endpointId, String eventType, String payload) {
        try {
            var digest = java.security.MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest((endpointId + "|" + eventType + "|" + payload)
                    .getBytes(java.nio.charset.StandardCharsets.UTF_8));
            return java.util.HexFormat.of().formatHex(hash);
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    public void invalidateEndpointCache(String endpointId) {
        endpointCache.remove(endpointId);
    }

    private java.util.Optional<WebhookEndpoint> resolveEndpoint(String endpointId) {
        Instant now = clock.instant();
        CachedEndpoint cached = endpointCache.get(endpointId);
        if (cached != null && cached.expiresAt().isAfter(now)) {
            return java.util.Optional.of(cached.endpoint());
        }
        if (endpointCache.size() >= MAX_ENDPOINT_CACHE_SIZE) {
            endpointCache.entrySet().removeIf(e -> !e.getValue().expiresAt().isAfter(now));
            if (endpointCache.size() >= MAX_ENDPOINT_CACHE_SIZE) {
                endpointCache.clear();
            }
        }
        java.util.Optional<WebhookEndpoint> loaded = repository.findEndpointById(endpointId);
        loaded.ifPresent(ep -> endpointCache.put(endpointId, new CachedEndpoint(ep, now.plus(ENDPOINT_CACHE_TTL))));
        return loaded;
    }
}
