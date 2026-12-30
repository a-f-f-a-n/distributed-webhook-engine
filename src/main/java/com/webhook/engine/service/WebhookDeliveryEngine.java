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
import com.webhook.engine.resilience.RateLimiter;
import com.webhook.engine.resilience.SieveCache;
import com.webhook.engine.security.HmacSigner;
import com.webhook.engine.security.SecretEncryptor;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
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
    private final RateLimiter rateLimiter;
    private final CircuitBreaker circuitBreaker;
    private final ExponentialBackoffJitter backoff;
    private final DeficitRoundRobinScheduler<QueueMessage> scheduler;
    private final IdempotencyStorePort idempotencyStore;
    private final Semaphore inFlightSemaphore;
    private final int maxInFlight;
    private final java.util.concurrent.ConcurrentLinkedQueue<String> pendingAcks =
            new java.util.concurrent.ConcurrentLinkedQueue<>();
    private final com.webhook.engine.resilience.AdaptiveEndpointController endpointController;
    private final ExecutorService deliveryExecutor =
            Executors.newVirtualThreadPerTaskExecutor();
    private final OutboxPort outbox;
    private final SecretEncryptor secretEncryptor;
    private static final Duration DEFAULT_DELIVERY_LEASE = Duration.ofSeconds(30);
    private static final Duration DEFAULT_MAX_EVENT_AGE = Duration.ofHours(24);
    private static final int ACK_BATCH_SIZE = 10;

    private final int maxAttempts;
    private final Duration deliveryLeaseDuration;
    private final Duration maxEventAge;
    private final Clock clock;
    private static final byte[] COLON = new byte[]{':'};
    private static final byte[] EQUALS = new byte[]{'='};
    private static final byte[] PIPE = new byte[]{'|'};
    private static final ThreadLocal<MessageDigest> THREAD_LOCAL_SHA256 = ThreadLocal.withInitial(() -> {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    });

    private final SieveCache<String, CachedEndpoint> endpointCache =
            new SieveCache<>(MAX_ENDPOINT_CACHE_SIZE);

    private static final class CachedEndpoint {
        final WebhookEndpoint endpoint;
        final Instant expiresAt;
        volatile SecretKeySpec cachedHmacKey;

        CachedEndpoint(WebhookEndpoint endpoint, Instant expiresAt) {
            this.endpoint = endpoint;
            this.expiresAt = expiresAt;
        }
    }

    private final Counter successCounter;
    private final Counter failureCounter;
    private final Counter dlqCounter;
    private final Counter rateLimitedCounter;
    private final Counter circuitOpenCounter;
    private final Counter deferredConcurrencyCounter;
    private final Counter deferredPrematureRetryCounter;
    private final Counter pollsCounter;
    private final Counter polledMessagesCounter;
    private final Counter visibilityRescheduleCallsCounter;
    private final Counter visibilityRescheduleItemsCounter;
    private final Timer deliveryTimer;
    private final Timer endToEndLatencyTimer;

    private WebhookDeliveryEngine(Builder b) {
        this.repository = Objects.requireNonNull(b.repository, "repository must not be null");
        this.queue = Objects.requireNonNull(b.queue, "queue must not be null");
        this.httpClient = Objects.requireNonNull(b.httpClient, "httpClient must not be null");
        this.clock = Objects.requireNonNull(b.clock, "clock must not be null");
        this.hmacSigner = Objects.requireNonNull(b.hmacSigner, "hmacSigner must not be null");
        this.rateLimiter = Objects.requireNonNull(b.rateLimiter, "rateLimiter must not be null");
        this.circuitBreaker = Objects.requireNonNull(b.circuitBreaker, "circuitBreaker must not be null");
        this.backoff = Objects.requireNonNull(b.backoff, "backoff must not be null");
        this.scheduler = b.scheduler != null ? b.scheduler : new DeficitRoundRobinScheduler<>();
        this.idempotencyStore = b.idempotencyStore != null
                ? b.idempotencyStore
                : new InMemoryIdempotencyStoreAdapter(this.clock);
        this.outbox = b.outbox;
        this.secretEncryptor = b.secretEncryptor;
        if (b.maxAttempts <= 0) {
            throw new IllegalArgumentException("maxAttempts must be > 0");
        }
        if (b.maxInFlightDeliveries <= 0) {
            throw new IllegalArgumentException("maxInFlightDeliveries must be > 0");
        }
        Objects.requireNonNull(b.deliveryLeaseDuration, "deliveryLeaseDuration must not be null");
        if (b.deliveryLeaseDuration.isNegative() || b.deliveryLeaseDuration.isZero()) {
            throw new IllegalArgumentException("deliveryLeaseDuration must be > 0");
        }
        Objects.requireNonNull(b.maxEventAge, "maxEventAge must not be null");
        if (b.maxEventAge.isNegative() || b.maxEventAge.isZero()) {
            throw new IllegalArgumentException("maxEventAge must be > 0");
        }
        this.maxInFlight = b.maxInFlightDeliveries;
        this.inFlightSemaphore = new Semaphore(this.maxInFlight);
        this.maxAttempts = b.maxAttempts;
        this.deliveryLeaseDuration = b.deliveryLeaseDuration;
        this.maxEventAge = b.maxEventAge;

        MeterRegistry registry = b.meterRegistry != null ? b.meterRegistry : new SimpleMeterRegistry();
        this.endpointController = b.endpointController != null
                ? b.endpointController
                : new com.webhook.engine.resilience.AdaptiveEndpointController(
                        MAX_IN_FLIGHT_PER_ENDPOINT, 2, MAX_IN_FLIGHT_PER_ENDPOINT * 2, registry);
        this.successCounter = registry.counter("webhook.delivery.success");
        this.failureCounter = registry.counter("webhook.delivery.failure");
        this.dlqCounter = registry.counter("webhook.delivery.dlq");
        this.rateLimitedCounter = registry.counter("webhook.delivery.rate_limited");
        this.circuitOpenCounter = registry.counter("webhook.delivery.circuit_open");
        this.deferredConcurrencyCounter = registry.counter("webhook.delivery.deferred.concurrency");
        this.deferredPrematureRetryCounter = registry.counter("webhook.delivery.deferred.premature_retry");
        this.pollsCounter = registry.counter("webhook.delivery.polls");
        this.polledMessagesCounter = registry.counter("webhook.delivery.polled_messages");
        this.visibilityRescheduleCallsCounter = registry.counter("webhook.delivery.visibility_reschedule.calls");
        this.visibilityRescheduleItemsCounter = registry.counter("webhook.delivery.visibility_reschedule.items");
        this.deliveryTimer = Timer.builder("webhook.delivery.latency")
                .minimumExpectedValue(Duration.ofMillis(1))
                .maximumExpectedValue(Duration.ofSeconds(15))
                .publishPercentileHistogram()
                .register(registry);
        this.endToEndLatencyTimer = Timer.builder("webhook.delivery.e2e.latency")
                .description("End-to-end latency from event ingestion or replay start to successful delivery")
                .serviceLevelObjectives(
                        Duration.ofMillis(50),
                        Duration.ofMillis(100),
                        Duration.ofMillis(250),
                        Duration.ofMillis(500),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(2),
                        Duration.ofSeconds(5),
                        Duration.ofSeconds(10),
                        Duration.ofSeconds(20),
                        Duration.ofSeconds(30),
                        Duration.ofSeconds(60),
                        Duration.ofSeconds(90),
                        Duration.ofSeconds(120),
                        Duration.ofSeconds(180),
                        Duration.ofSeconds(300),
                        Duration.ofSeconds(600))
                .register(registry);
        Gauge.builder("webhook.delivery.in_flight", this.inFlightSemaphore,
                sem -> this.maxInFlight - sem.availablePermits())
                .register(registry);
    }

    public static Builder builder(
            WebhookRepositoryPort repository,
            WebhookQueuePort queue,
            WebhookHttpClientPort httpClient) {
        return new Builder(repository, queue, httpClient);
    }

    public static final class Builder {
        private final WebhookRepositoryPort repository;
        private final WebhookQueuePort queue;
        private final WebhookHttpClientPort httpClient;
        private HmacSigner hmacSigner;
        private RateLimiter rateLimiter;
        private CircuitBreaker circuitBreaker;
        private ExponentialBackoffJitter backoff;
        private DeficitRoundRobinScheduler<QueueMessage> scheduler;
        private IdempotencyStorePort idempotencyStore;
        private OutboxPort outbox;
        private SecretEncryptor secretEncryptor;
        private MeterRegistry meterRegistry;
        private com.webhook.engine.resilience.AdaptiveEndpointController endpointController;
        private int maxAttempts = 5;
        private int maxInFlightDeliveries = DEFAULT_MAX_IN_FLIGHT;
        private Duration deliveryLeaseDuration = DEFAULT_DELIVERY_LEASE;
        private Duration maxEventAge = DEFAULT_MAX_EVENT_AGE;
        private Clock clock = Clock.systemUTC();

        private Builder(
                WebhookRepositoryPort repository,
                WebhookQueuePort queue,
                WebhookHttpClientPort httpClient) {
            this.repository = repository;
            this.queue = queue;
            this.httpClient = httpClient;
        }

        public Builder hmacSigner(HmacSigner hmacSigner) { this.hmacSigner = hmacSigner; return this; }
        public Builder rateLimiter(RateLimiter rateLimiter) { this.rateLimiter = rateLimiter; return this; }
        public Builder circuitBreaker(CircuitBreaker circuitBreaker) { this.circuitBreaker = circuitBreaker; return this; }
        public Builder backoff(ExponentialBackoffJitter backoff) { this.backoff = backoff; return this; }
        public Builder scheduler(DeficitRoundRobinScheduler<QueueMessage> scheduler) { this.scheduler = scheduler; return this; }
        public Builder idempotencyStore(IdempotencyStorePort idempotencyStore) { this.idempotencyStore = idempotencyStore; return this; }
        public Builder outbox(OutboxPort outbox) { this.outbox = outbox; return this; }
        public Builder secretEncryptor(SecretEncryptor secretEncryptor) { this.secretEncryptor = secretEncryptor; return this; }
        public Builder meterRegistry(MeterRegistry meterRegistry) { this.meterRegistry = meterRegistry; return this; }
        public Builder endpointController(com.webhook.engine.resilience.AdaptiveEndpointController endpointController) {
            this.endpointController = endpointController;
            return this;
        }
        public Builder maxAttempts(int maxAttempts) { this.maxAttempts = maxAttempts; return this; }
        public Builder maxInFlightDeliveries(int maxInFlightDeliveries) { this.maxInFlightDeliveries = maxInFlightDeliveries; return this; }
        public Builder deliveryLeaseDuration(Duration deliveryLeaseDuration) { this.deliveryLeaseDuration = deliveryLeaseDuration; return this; }
        public Builder maxEventAge(Duration maxEventAge) { this.maxEventAge = maxEventAge; return this; }
        public Builder clock(Clock clock) { this.clock = clock; return this; }

        public WebhookDeliveryEngine build() {
            return new WebhookDeliveryEngine(this);
        }
    }

    public Optional<WebhookEndpoint> findEndpointCached(String endpointId) {
        return resolveEndpoint(endpointId);
    }

    public WebhookEvent submit(WebhookEvent event) {
        return submit(event, null, null);
    }

    public WebhookEvent submit(WebhookEvent event, String idempotencyKey) {
        return submit(event, idempotencyKey, null);
    }

    public WebhookEvent submit(WebhookEvent event, String idempotencyKey, String preSerializedEventJson) {
        WebhookEndpoint endpoint = resolveEndpoint(event.endpointId())
                .orElseThrow(() -> new IllegalArgumentException("Unknown endpoint: " + event.endpointId()));
        String fingerprint = (idempotencyKey != null && !idempotencyKey.isBlank())
                ? computeFingerprint(event.endpointId(), event.eventType(), event.payload(), event.headers())
                : "";
        IdempotencyStorePort.AcquireResult result = repository.ingestAtomically(
                event, endpoint.tenantId(), idempotencyKey, fingerprint, IDEMPOTENCY_TTL,
                idempotencyStore, outbox, preSerializedEventJson);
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
        flushPendingAcks();
        int availablePermits = inFlightSemaphore.availablePermits();
        if (availablePermits <= 0) {
            return;
        }
        int batchLimit = Math.min(maxInFlight, availablePermits);
        pollsCounter.increment();
        List<QueueMessage> polled = queue.poll(batchLimit);
        if (!polled.isEmpty()) {
            polledMessagesCounter.increment(polled.size());
        }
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
                        DeliveryResult result = deliver(msg.event(), msg.receiptHandle());
                        if (result.shouldAcknowledge()) {
                            enqueueAck(msg.receiptHandle());
                        }
                    } catch (RuntimeException ex) {
                        log.error("Unexpected failure delivering event {}; leaving unacknowledged for recovery",
                                msg.event().eventId(), ex);
                    } finally {
                        inFlightSemaphore.release();
                        if (inFlightSemaphore.availablePermits() >= maxInFlight) {
                            flushPendingAcks();
                        }
                    }
                });
            } catch (RejectedExecutionException ex) {
                inFlightSemaphore.release();
            }
        }
    }

    private void enqueueAck(String receiptHandle) {
        if (receiptHandle == null || receiptHandle.isBlank()) {
            return;
        }
        pendingAcks.add(receiptHandle);
        if (pendingAcks.size() >= ACK_BATCH_SIZE) {
            flushPendingAcks();
        }
    }

    void flushPendingAcks() {
        while (true) {
            java.util.ArrayList<String> chunk = new java.util.ArrayList<>(ACK_BATCH_SIZE);
            while (chunk.size() < ACK_BATCH_SIZE) {
                String handle = pendingAcks.poll();
                if (handle == null) {
                    break;
                }
                chunk.add(handle);
            }
            if (chunk.isEmpty()) {
                return;
            }
            try {
                queue.acknowledgeBatch(chunk);
            } catch (RuntimeException ex) {
                log.warn("Failed to acknowledge batch of {} SQS messages; visibility timeout will recover them",
                        chunk.size(), ex);
            }
            if (chunk.size() < ACK_BATCH_SIZE) {
                return;
            }
        }
    }

    private boolean recordVisibilityReschedule(String receiptHandle, int delaySeconds) {
        visibilityRescheduleCallsCounter.increment();
        visibilityRescheduleItemsCounter.increment();
        return queue.rescheduleVisibility(receiptHandle, delaySeconds);
    }

    @PreDestroy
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
        flushPendingAcks();
    }

    public DeliveryResult deliver(WebhookEvent incoming) {
        return deliver(incoming, null);
    }

    DeliveryResult deliver(WebhookEvent incoming, String receiptHandle) {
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
            deferredPrematureRetryCounter.increment();
            if (receiptHandle != null) {
                long remainingSeconds = Math.max(1L,
                        (Duration.between(now, current.nextAttemptAt()).toMillis() + 999L) / 1000L);
                recordVisibilityReschedule(receiptHandle, (int) Math.min(900L, remainingSeconds));
            }
            return DeliveryResult.deferred("Not yet due for retry");
        }

        if (!endpointController.tryAcquireSlot(current.endpointId())) {
            deferredConcurrencyCounter.increment();
            if (receiptHandle != null) {
                recordVisibilityReschedule(receiptHandle, 1);
            }
            log.debug("Endpoint {} reached per-endpoint concurrency limit ({}); deferring event {}",
                    current.endpointId(), endpointController.currentConcurrencyLimit(current.endpointId()), current.eventId());
            return DeliveryResult.deferred("Endpoint concurrency limit reached");
        }
        try {
            CachedEndpoint cachedEndpoint = resolveCachedEndpoint(current.endpointId()).orElse(null);
            if (cachedEndpoint == null || !cachedEndpoint.endpoint.enabled()) {
                WebhookEvent claimed = repository.tryClaimForDelivery(current, now, now.plus(deliveryLeaseDuration)).orElse(null);
                if (claimed == null) {
                    log.debug("Event {} already claimed by another worker; leaving unacknowledged for recovery", current.eventId());
                    return DeliveryResult.deferred("Delivery already claimed");
                }
                String reason = cachedEndpoint == null ? "Endpoint not found" : "Endpoint disabled";
                return deadLetterWithOutbox(claimed, reason, "disabled-endpoint");
            }
            WebhookEndpoint endpoint = cachedEndpoint.endpoint;

            Duration age = Duration.between(current.generationStartedAt(), now);
            if (age.compareTo(maxEventAge) >= 0) {
                WebhookEvent claimed = repository.tryClaimForDelivery(current, now, now.plus(deliveryLeaseDuration)).orElse(null);
                if (claimed == null) {
                    log.debug("Event {} already claimed by another worker; leaving unacknowledged for recovery", current.eventId());
                    return DeliveryResult.deferred("Delivery already claimed");
                }
                String reason = "Max event age (" + maxEventAge.toHours() + "h) exceeded";
                return deadLetterWithOutbox(claimed, reason, "max-age");
            }

            if (!circuitBreaker.allowRequest(endpoint.id())) {
                circuitOpenCounter.increment();
                int openSeconds = (int) Math.max(1L, circuitBreaker.getOpenDuration().toSeconds());
                if (receiptHandle != null && recordVisibilityReschedule(receiptHandle, openSeconds)) {
                    return DeliveryResult.deferred("Circuit breaker OPEN for endpoint " + endpoint.id());
                }
                WebhookEvent claimed = repository.tryClaimForDelivery(current, now, now.plus(deliveryLeaseDuration)).orElse(null);
                if (claimed == null) {
                    log.debug("Event {} already claimed by another worker; leaving unacknowledged for recovery", current.eventId());
                    return DeliveryResult.deferred("Delivery already claimed");
                }
                return scheduleRetryOrDeadLetter(
                        claimed, 0, "Circuit breaker OPEN for endpoint " + endpoint.id(),
                        false, null, circuitBreaker.getOpenDuration());
            }

            boolean probeCompleted = false;
            try {
                double effectiveRate = endpointController.effectiveRate(endpoint.id(), endpoint.maxRequestsPerSecond());
                if (!rateLimiter.tryAcquire(endpoint.id(), endpoint.burstCapacity(), effectiveRate)) {
                    rateLimitedCounter.increment();
                    long delayMillis = 1000L + ThreadLocalRandom.current().nextLong(500);
                    Duration delay = Duration.ofMillis(delayMillis);
                    int sqsDelaySeconds = (int) Math.ceil(delayMillis / 1000.0);
                    if (receiptHandle != null && recordVisibilityReschedule(receiptHandle, sqsDelaySeconds)) {
                        return DeliveryResult.deferred("Rate limit exceeded");
                    }
                    WebhookEvent claimed = repository.tryClaimForDelivery(current, now, now.plus(deliveryLeaseDuration)).orElse(null);
                    if (claimed == null) {
                        log.debug("Event {} already claimed by another worker; leaving unacknowledged for recovery", current.eventId());
                        return DeliveryResult.deferred("Delivery already claimed");
                    }
                    WebhookEvent rescheduled = claimed.withRetry(claimed.attemptCount(), now.plus(delay), "Rate limit exceeded");
                    if (!transitionWithOutbox(claimed, rescheduled, OutboxPort.Destination.MAIN, sqsDelaySeconds)) {
                        log.warn("Stale delivery lease for event {} (version {}); skipping rate-limit reschedule",
                                claimed.eventId(), claimed.version());
                        return DeliveryResult.expiredLease();
                    }
                    return DeliveryResult.retryScheduled(429, "Rate limit exceeded");
                }

                WebhookEvent claimed = repository.tryClaimForDelivery(current, now, now.plus(deliveryLeaseDuration)).orElse(null);
                if (claimed == null) {
                    log.debug("Event {} already claimed by another worker; leaving unacknowledged for recovery", current.eventId());
                    return DeliveryResult.deferred("Delivery already claimed");
                }

                String signature;
                try {
                    SecretKeySpec hmacKey = cachedEndpoint.cachedHmacKey;
                    if (hmacKey == null) {
                        String plaintextSecret = secretEncryptor != null
                                ? secretEncryptor.decrypt(endpoint.signingSecret())
                                : endpoint.signingSecret();
                        hmacKey = hmacSigner.createKeySpec(plaintextSecret);
                        cachedEndpoint.cachedHmacKey = hmacKey;
                    }
                    signature = hmacSigner.sign(hmacKey, now, claimed.payload());
                } catch (IllegalArgumentException | IllegalStateException e) {
                    String reason = "Credential/signing error: " + e.getMessage();
                    DeliveryResult result = deadLetterWithOutbox(claimed, reason, "crypto-error");
                    if (result.resultingStatus() == DeliveryStatus.DEAD_LETTER) {
                        log.error("Moved webhook event {} to DLQ due to credential/signing failure: {}",
                                claimed.eventId(), e.getMessage());
                    }
                    return result;
                }

                Map<String, String> headers = new HashMap<>();
                claimed.headers().forEach((k, v) -> {
                    if (!k.toLowerCase().startsWith("x-webhook-")) {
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
                int statusCode = response.statusCode();
                if (success) {
                    endpointController.recordLatency(endpoint.id(), elapsedNanos, false);
                    endpointController.recordReceiverSuccess(endpoint.id());
                } else if (statusCode == 429) {
                    endpointController.recordLatency(endpoint.id(), elapsedNanos, true);
                    endpointController.recordReceiver429(endpoint.id());
                } else if (statusCode == 0 || statusCode == 408 || statusCode >= 500) {
                    endpointController.recordLatency(endpoint.id(), elapsedNanos, true);
                }
                String error = success ? null : (response.errorMessage() != null
                        ? response.errorMessage()
                        : "HTTP " + statusCode);

                DeliveryAttempt attempt = new DeliveryAttempt(
                        claimed.eventId(),
                        claimed.replayGeneration(),
                        nextAttemptNumber,
                        statusCode,
                        success,
                        error,
                        latency,
                        now
                );

                if (success) {
                    WebhookEvent delivered = claimed.withDelivered();
                    if (!repository.transitionWithAttempt(claimed, delivered, attempt)) {
                        log.warn("Stale delivery lease for event {} (version {}); skipping delivered transition", claimed.eventId(), claimed.version());
                        return DeliveryResult.expiredLease();
                    }
                    successCounter.increment();
                    Duration e2eLatency = Duration.between(claimed.generationStartedAt(), clock.instant());
                    if (!e2eLatency.isNegative()) {
                        endToEndLatencyTimer.record(e2eLatency);
                    }
                    circuitBreaker.recordSuccess(endpoint.id());
                    probeCompleted = true;
                    log.debug("Delivered webhook event {} to {} on attempt {}", claimed.eventId(), endpoint.targetUrl(), nextAttemptNumber);
                    return DeliveryResult.success(statusCode);
                }

                if (!isRetryableStatus(statusCode)) {
                    WebhookEvent dead = claimed.withDeadLetter(nextAttemptNumber, "Permanent failure: " + error);
                    if (!transitionWithOutbox(claimed, dead, attempt, OutboxPort.Destination.DLQ, 0)) {
                        log.warn("Stale delivery lease for event {} (version {}); skipping permanent failure transition", claimed.eventId(), claimed.version());
                        return DeliveryResult.expiredLease();
                    }
                    failureCounter.increment();
                    dlqCounter.increment();
                    log.warn("Permanent HTTP {} for event {}; moved directly to DLQ", statusCode, claimed.eventId());
                    return DeliveryResult.deadLettered(statusCode, error);
                }

                DeliveryResult retryResult = scheduleRetryOrDeadLetter(claimed, statusCode, error, true, attempt, null);
                if (!retryResult.leaseExpired()) {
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
            endpointController.releaseSlot(current.endpointId());
        }
    }

    private DeliveryResult deadLetterWithOutbox(WebhookEvent claimed, String reason, String context) {
        WebhookEvent dead = claimed.withDeadLetter(claimed.attemptCount(), reason);
        if (!transitionWithOutbox(claimed, dead, OutboxPort.Destination.DLQ, 0)) {
            log.warn("Stale delivery lease for event {} (version {}); skipping {} DLQ transition",
                    claimed.eventId(), claimed.version(), context);
            return DeliveryResult.expiredLease();
        }
        dlqCounter.increment();
        return DeliveryResult.deadLettered(0, reason);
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
                return DeliveryResult.expiredLease();
            }
            dlqCounter.increment();
            log.warn("Moved webhook event {} to DLQ after {} attempts: {}", event.eventId(), nextAttemptCount, error);
            return DeliveryResult.deadLettered(statusCode, error);
        }

        Duration delay = overrideDelay != null
                ? overrideDelay
                : backoff.nextDelay(nextAttemptCount - 1);
        int delaySeconds = delay.isZero()
                ? 0
                : (int) Math.min(900L, Math.max(1L, (delay.toMillis() + 999L) / 1000L));
        Instant nextAttemptAt = clock.instant().plus(delay);
        WebhookEvent retryEvent = event.withRetry(nextAttemptCount, nextAttemptAt, error);
        if (!transitionWithOutbox(event, retryEvent, attempt, OutboxPort.Destination.MAIN, delaySeconds)) {
            log.warn("Stale delivery lease for event {} (version {}); skipping retry transition", event.eventId(), event.version());
            return DeliveryResult.expiredLease();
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
            OutboxPublisher.dispatchToQueue(queue, destination, delaySeconds, next);
        }
        return true;
    }

    static String computeFingerprint(
            String endpointId,
            String eventType,
            String payload,
            Map<String, String> headers) {
        MessageDigest digest = THREAD_LOCAL_SHA256.get();
        digest.reset();
        updateLengthPrefixed(digest, endpointId);
        digest.update(PIPE);
        updateLengthPrefixed(digest, eventType);
        digest.update(PIPE);
        updateLengthPrefixed(digest, payload);
        digest.update(PIPE);
        if (headers != null && !headers.isEmpty()) {
            List<Map.Entry<String, String>> sorted = new ArrayList<>(headers.entrySet());
            sorted.sort(Map.Entry.<String, String>comparingByKey()
                    .thenComparing(Map.Entry.comparingByValue()));
            digest.update(Integer.toString(sorted.size()).getBytes(StandardCharsets.UTF_8));
            for (Map.Entry<String, String> entry : sorted) {
                digest.update(PIPE);
                updateLengthPrefixed(digest, entry.getKey());
                digest.update(EQUALS);
                updateLengthPrefixed(digest, entry.getValue());
            }
        } else {
            digest.update((byte) '0');
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void updateLengthPrefixed(MessageDigest digest, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        digest.update(Integer.toString(bytes.length).getBytes(StandardCharsets.UTF_8));
        digest.update(COLON);
        digest.update(bytes);
    }

    public void invalidateEndpointCache(String endpointId) {
        endpointCache.invalidate(endpointId);
    }

    private Optional<WebhookEndpoint> resolveEndpoint(String endpointId) {
        return resolveCachedEndpoint(endpointId).map(c -> c.endpoint);
    }

    private Optional<CachedEndpoint> resolveCachedEndpoint(String endpointId) {
        Instant now = clock.instant();
        CachedEndpoint cached = endpointCache.get(endpointId);
        if (cached != null && cached.expiresAt.isAfter(now)) {
            return Optional.of(cached);
        }
        Optional<WebhookEndpoint> loaded = repository.findEndpointById(endpointId);
        if (loaded.isEmpty()) {
            return Optional.empty();
        }
        CachedEndpoint entry = new CachedEndpoint(loaded.get(), now.plus(ENDPOINT_CACHE_TTL));
        endpointCache.put(endpointId, entry);
        return Optional.of(entry);
    }
}
