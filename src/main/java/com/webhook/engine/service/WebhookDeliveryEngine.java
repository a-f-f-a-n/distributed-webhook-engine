package com.webhook.engine.service;

import com.webhook.engine.domain.DeliveryAttempt;
import com.webhook.engine.domain.DeliveryResult;
import com.webhook.engine.domain.WebhookEndpoint;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.WebhookHttpClientPort;
import com.webhook.engine.port.WebhookHttpClientPort.HttpResponse;
import com.webhook.engine.port.WebhookQueuePort;
import com.webhook.engine.port.WebhookRepositoryPort;
import com.webhook.engine.resilience.CircuitBreaker;
import com.webhook.engine.resilience.DeficitRoundRobinScheduler;
import com.webhook.engine.resilience.ExponentialBackoffJitter;
import com.webhook.engine.resilience.TokenBucketRateLimiter;
import com.webhook.engine.security.HmacSigner;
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

public class WebhookDeliveryEngine {

    private static final Logger log = LoggerFactory.getLogger(WebhookDeliveryEngine.class);

    public static final String HEADER_SIGNATURE = "X-Webhook-Signature";
    public static final String HEADER_EVENT_ID = "X-Webhook-Event-Id";
    public static final String HEADER_EVENT_TYPE = "X-Webhook-Event-Type";
    public static final String HEADER_TIMESTAMP = "X-Webhook-Timestamp";

    private final WebhookRepositoryPort repository;
    private final WebhookQueuePort queue;
    private final WebhookHttpClientPort httpClient;
    private final HmacSigner hmacSigner;
    private final TokenBucketRateLimiter rateLimiter;
    private final CircuitBreaker circuitBreaker;
    private final ExponentialBackoffJitter backoff;
    private final DeficitRoundRobinScheduler<WebhookEvent> scheduler;
    private final int maxAttempts;
    private final Clock clock;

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
                new DeficitRoundRobinScheduler<>(), maxAttempts, clock);
    }

    public WebhookDeliveryEngine(
            WebhookRepositoryPort repository,
            WebhookQueuePort queue,
            WebhookHttpClientPort httpClient,
            HmacSigner hmacSigner,
            TokenBucketRateLimiter rateLimiter,
            CircuitBreaker circuitBreaker,
            ExponentialBackoffJitter backoff,
            DeficitRoundRobinScheduler<WebhookEvent> scheduler,
            int maxAttempts,
            Clock clock) {
        this.repository = Objects.requireNonNull(repository);
        this.queue = Objects.requireNonNull(queue);
        this.httpClient = Objects.requireNonNull(httpClient);
        this.hmacSigner = Objects.requireNonNull(hmacSigner);
        this.rateLimiter = Objects.requireNonNull(rateLimiter);
        this.circuitBreaker = Objects.requireNonNull(circuitBreaker);
        this.backoff = Objects.requireNonNull(backoff);
        this.scheduler = Objects.requireNonNull(scheduler);
        if (maxAttempts <= 0) {
            throw new IllegalArgumentException("maxAttempts must be > 0");
        }
        this.maxAttempts = maxAttempts;
        this.clock = Objects.requireNonNull(clock);
    }

    public WebhookEvent submit(WebhookEvent event) {
        repository.findEndpointById(event.endpointId())
                .orElseThrow(() -> new IllegalArgumentException("Unknown endpoint: " + event.endpointId()));
        repository.saveEvent(event);
        queue.enqueue(event);
        return event;
    }

    @Scheduled(fixedDelayString = "${webhook.engine.poll-interval-ms:200}")
    public void pollAndDeliver() {
        List<WebhookEvent> polled = queue.poll(50);
        for (WebhookEvent event : polled) {
            String tenantKey = repository.findEndpointById(event.endpointId())
                    .map(WebhookEndpoint::tenantId)
                    .orElse(event.endpointId());
            scheduler.enqueue(tenantKey, event);
        }
        List<WebhookEvent> fairBatch = scheduler.pollBatch(10);
        for (WebhookEvent event : fairBatch) {
            deliver(event);
        }
    }

    public DeliveryResult deliver(WebhookEvent event) {
        WebhookEndpoint endpoint = repository.findEndpointById(event.endpointId()).orElse(null);
        if (endpoint == null || !endpoint.enabled()) {
            String reason = endpoint == null ? "Endpoint not found" : "Endpoint disabled";
            WebhookEvent dead = event.withDeadLetter(event.attemptCount(), reason);
            repository.saveEvent(dead);
            queue.enqueueDeadLetter(dead);
            return DeliveryResult.deadLettered(0, reason);
        }

        if (!circuitBreaker.allowRequest(endpoint.id())) {
            return scheduleRetryOrDeadLetter(event, 0, "Circuit breaker OPEN for endpoint " + endpoint.id(), false);
        }

        if (!rateLimiter.tryAcquire(endpoint.id(), endpoint.burstCapacity(), endpoint.maxRequestsPerSecond())) {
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
        Duration latency = Duration.ofNanos(System.nanoTime() - startNanos);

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
            circuitBreaker.recordSuccess(endpoint.id());
            WebhookEvent delivered = event.withDelivered();
            repository.saveEvent(delivered);
            log.debug("Delivered webhook event {} to {} on attempt {}", event.eventId(), endpoint.targetUrl(), nextAttemptNumber);
            return DeliveryResult.success(response.statusCode());
        }

        circuitBreaker.recordFailure(endpoint.id());
        return scheduleRetryOrDeadLetter(event, response.statusCode(), error, true);
    }

    private DeliveryResult scheduleRetryOrDeadLetter(WebhookEvent event, int statusCode, String error, boolean incrementAttempt) {
        int nextAttemptCount = incrementAttempt ? event.attemptCount() + 1 : event.attemptCount();
        if (nextAttemptCount >= maxAttempts) {
            WebhookEvent dead = event.withDeadLetter(nextAttemptCount, error);
            repository.saveEvent(dead);
            queue.enqueueDeadLetter(dead);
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
}
