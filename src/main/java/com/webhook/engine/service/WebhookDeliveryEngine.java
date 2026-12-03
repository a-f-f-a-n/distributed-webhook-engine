package com.webhook.engine.service;

import com.webhook.engine.adapter.memory.InMemoryIdempotencyStoreAdapter;
import com.webhook.engine.domain.DeliveryAttempt;
import com.webhook.engine.domain.DeliveryResult;
import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEndpoint;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.IdempotencyStorePort;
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

public class WebhookDeliveryEngine {

    private static final Logger log = LoggerFactory.getLogger(WebhookDeliveryEngine.class);

    public static final String HEADER_SIGNATURE = "X-Webhook-Signature";
    public static final String HEADER_EVENT_ID = "X-Webhook-Event-Id";
    public static final String HEADER_EVENT_TYPE = "X-Webhook-Event-Type";
    public static final String HEADER_TIMESTAMP = "X-Webhook-Timestamp";
    private static final Duration IDEMPOTENCY_TTL = Duration.ofHours(24);
    private static final Duration ENDPOINT_CACHE_TTL = Duration.ofSeconds(30);
    private static final int DEFAULT_MAX_IN_FLIGHT = 32;
    private static final int DEFAULT_MAX_SCHEDULER_BACKLOG = 200;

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
    private final int maxAttempts;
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
                new SimpleMeterRegistry(), maxAttempts, DEFAULT_MAX_IN_FLIGHT, clock);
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
                scheduler, idempotencyStore, meterRegistry, maxAttempts, DEFAULT_MAX_IN_FLIGHT, clock);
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
            int maxInFlightDeliveries,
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
        if (maxAttempts <= 0) {
            throw new IllegalArgumentException("maxAttempts must be > 0");
        }
        if (maxInFlightDeliveries <= 0) {
            throw new IllegalArgumentException("maxInFlightDeliveries must be > 0");
        }
        this.inFlightSemaphore = new Semaphore(maxInFlightDeliveries);
        this.maxAttempts = maxAttempts;
        this.clock = Objects.requireNonNull(clock);

        Objects.requireNonNull(meterRegistry);
        this.successCounter = meterRegistry.counter("webhook.delivery.success");
        this.failureCounter = meterRegistry.counter("webhook.delivery.failure");
        this.dlqCounter = meterRegistry.counter("webhook.delivery.dlq");
        this.rateLimitedCounter = meterRegistry.counter("webhook.delivery.rate_limited");
        this.circuitOpenCounter = meterRegistry.counter("webhook.delivery.circuit_open");
        this.deliveryTimer = meterRegistry.timer("webhook.delivery.latency");
    }

    public WebhookEvent submit(WebhookEvent event) {
        return submit(event, null);
    }

    public WebhookEvent submit(WebhookEvent event, String idempotencyKey) {
        resolveEndpoint(event.endpointId())
                .orElseThrow(() -> new IllegalArgumentException("Unknown endpoint: " + event.endpointId()));
        if (idempotencyKey != null && !idempotencyKey.isBlank()) {
            boolean acquired = idempotencyStore.tryAcquire(idempotencyKey, IDEMPOTENCY_TTL);
            if (!acquired) {
                throw new DuplicateEventException(idempotencyKey);
            }
        }
        repository.saveEvent(event);
        queue.enqueue(event);
        return event;
    }

    public int replayDeadLetters(String endpointIdFilter) {
        List<WebhookEvent> deadLetters = repository.findEventsByStatus(DeliveryStatus.DEAD_LETTER);
        int replayed = 0;
        for (WebhookEvent dead : deadLetters) {
            if (endpointIdFilter != null && !endpointIdFilter.isBlank() && !endpointIdFilter.equals(dead.endpointId())) {
                continue;
            }
            WebhookEvent reset = new WebhookEvent(
                    dead.eventId(),
                    dead.endpointId(),
                    dead.eventType(),
                    dead.payload(),
                    dead.headers(),
                    0,
                    DeliveryStatus.PENDING,
                    dead.createdAt(),
                    null,
                    null
            );
            repository.saveEvent(reset);
            queue.enqueue(reset);
            replayed++;
        }
        return replayed;
    }

    @Scheduled(fixedDelayString = "${webhook.engine.poll-interval-ms:200}")
    public void pollAndDeliver() {
        int availablePermits = inFlightSemaphore.availablePermits();
        if (availablePermits <= 0) {
            return;
        }
        int pendingInScheduler = scheduler.pendingCount();
        if (pendingInScheduler < DEFAULT_MAX_SCHEDULER_BACKLOG) {
            int toPoll = Math.min(50, DEFAULT_MAX_SCHEDULER_BACKLOG - pendingInScheduler);
            List<QueueMessage> polled = queue.poll(toPoll);
            for (QueueMessage msg : polled) {
                String tenantKey = resolveEndpoint(msg.event().endpointId())
                        .map(WebhookEndpoint::tenantId)
                        .orElse(msg.event().endpointId());
                scheduler.enqueue(tenantKey, msg);
            }
        }
        int batchLimit = Math.min(10, availablePermits);
        List<QueueMessage> fairBatch = scheduler.pollBatch(batchLimit);
        if (fairBatch.isEmpty()) {
            return;
        }
        try (var executor = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            for (QueueMessage msg : fairBatch) {
                if (!inFlightSemaphore.tryAcquire()) {
                    String tenantKey = resolveEndpoint(msg.event().endpointId())
                            .map(WebhookEndpoint::tenantId)
                            .orElse(msg.event().endpointId());
                    scheduler.enqueue(tenantKey, msg);
                    continue;
                }
                executor.submit(() -> {
                    try {
                        deliver(msg.event());
                        queue.acknowledge(msg.receiptHandle());
                    } catch (RuntimeException ex) {
                        log.error("Unexpected failure delivering event {}; leaving unacknowledged for recovery",
                                msg.event().eventId(), ex);
                    } finally {
                        inFlightSemaphore.release();
                    }
                });
            }
        }
    }

    public DeliveryResult deliver(WebhookEvent event) {
        WebhookEndpoint endpoint = resolveEndpoint(event.endpointId()).orElse(null);
        if (endpoint == null || !endpoint.enabled()) {
            String reason = endpoint == null ? "Endpoint not found" : "Endpoint disabled";
            WebhookEvent dead = event.withDeadLetter(event.attemptCount(), reason);
            repository.saveEvent(dead);
            queue.enqueueDeadLetter(dead);
            dlqCounter.increment();
            return DeliveryResult.deadLettered(0, reason);
        }

        if (!circuitBreaker.allowRequest(endpoint.id())) {
            circuitOpenCounter.increment();
            return scheduleRetryOrDeadLetter(event, 0, "Circuit breaker OPEN for endpoint " + endpoint.id(), false);
        }

        if (!rateLimiter.tryAcquire(endpoint.id(), endpoint.burstCapacity(), endpoint.maxRequestsPerSecond())) {
            rateLimitedCounter.increment();
            Duration delay = Duration.ofSeconds(1);
            WebhookEvent rescheduled = event.withRetry(event.attemptCount(), clock.instant().plus(delay), "Rate limit exceeded");
            repository.saveEvent(rescheduled);
            queue.enqueueDelayed(rescheduled, delay);
            return DeliveryResult.retryScheduled(429, "Rate limit exceeded");
        }

        Instant now = clock.instant();
        String signature = hmacSigner.sign(endpoint.signingSecret(), now, event.payload());

        Map<String, String> headers = new HashMap<>(event.headers());
        headers.put(HEADER_SIGNATURE, signature);
        headers.put(HEADER_EVENT_ID, event.eventId());
        headers.put(HEADER_EVENT_TYPE, event.eventType());
        headers.put(HEADER_TIMESTAMP, Long.toString(now.getEpochSecond()));

        long startNanos = System.nanoTime();
        HttpResponse response = httpClient.post(endpoint.targetUrl(), event.payload(), headers);
        long elapsedNanos = System.nanoTime() - startNanos;
        Duration latency = Duration.ofNanos(elapsedNanos);
        deliveryTimer.record(elapsedNanos, TimeUnit.NANOSECONDS);

        int nextAttemptNumber = event.attemptCount() + 1;
        boolean success = response.is2xx();
        String error = success ? null : (response.errorMessage() != null
                ? response.errorMessage()
                : "HTTP " + response.statusCode());

        repository.recordAttempt(new DeliveryAttempt(
                event.eventId(),
                nextAttemptNumber,
                response.statusCode(),
                success,
                error,
                latency,
                now
        ));

        if (success) {
            successCounter.increment();
            circuitBreaker.recordSuccess(endpoint.id());
            WebhookEvent delivered = event.withDelivered();
            repository.saveEvent(delivered);
            log.debug("Delivered webhook event {} to {} on attempt {}", event.eventId(), endpoint.targetUrl(), nextAttemptNumber);
            return DeliveryResult.success(response.statusCode());
        }

        failureCounter.increment();
        if (!isRetryableStatus(response.statusCode())) {
            WebhookEvent dead = event.withDeadLetter(nextAttemptNumber, "Permanent failure: " + error);
            repository.saveEvent(dead);
            queue.enqueueDeadLetter(dead);
            dlqCounter.increment();
            log.warn("Permanent HTTP {} for event {}; moved directly to DLQ", response.statusCode(), event.eventId());
            return DeliveryResult.deadLettered(response.statusCode(), error);
        }

        circuitBreaker.recordFailure(endpoint.id());
        return scheduleRetryOrDeadLetter(event, response.statusCode(), error, true);
    }

    static boolean isRetryableStatus(int statusCode) {
        if (statusCode == 0 || statusCode == 408 || statusCode == 429) {
            return true;
        }
        return statusCode >= 500 && statusCode < 600;
    }

    private DeliveryResult scheduleRetryOrDeadLetter(WebhookEvent event, int statusCode, String error, boolean incrementAttempt) {
        int nextAttemptCount = incrementAttempt ? event.attemptCount() + 1 : event.attemptCount();
        if (nextAttemptCount >= maxAttempts) {
            WebhookEvent dead = event.withDeadLetter(nextAttemptCount, error);
            repository.saveEvent(dead);
            queue.enqueueDeadLetter(dead);
            dlqCounter.increment();
            log.warn("Moved webhook event {} to DLQ after {} attempts: {}", event.eventId(), nextAttemptCount, error);
            return DeliveryResult.deadLettered(statusCode, error);
        }

        Duration delay = backoff.nextDelay(nextAttemptCount - 1 < 0 ? 0 : nextAttemptCount - 1);
        Instant nextAttemptAt = clock.instant().plus(delay);
        WebhookEvent retryEvent = event.withRetry(nextAttemptCount, nextAttemptAt, error);
        repository.saveEvent(retryEvent);
        queue.enqueueDelayed(retryEvent, delay);
        log.info("Scheduled retry {} for webhook event {} in {} ms: {}", nextAttemptCount, event.eventId(), delay.toMillis(), error);
        return DeliveryResult.retryScheduled(statusCode, error);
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
        java.util.Optional<WebhookEndpoint> loaded = repository.findEndpointById(endpointId);
        loaded.ifPresent(ep -> endpointCache.put(endpointId, new CachedEndpoint(ep, now.plus(ENDPOINT_CACHE_TTL))));
        return loaded;
    }
}
