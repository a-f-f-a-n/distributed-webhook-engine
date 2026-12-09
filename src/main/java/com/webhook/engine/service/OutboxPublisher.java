package com.webhook.engine.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.IdempotencyStorePort;
import com.webhook.engine.port.OutboxPort;
import com.webhook.engine.port.OutboxPort.Destination;
import com.webhook.engine.port.OutboxPort.OutboxEntry;
import com.webhook.engine.port.WebhookQueuePort;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import software.amazon.awssdk.services.sqs.model.SqsException;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * Bounded, retryable outbox publisher that forwards durable outbox records to SQS/queue
 * and marks them SENT only after queue acceptance.
 */
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);
    private static final Duration LEASE_DURATION = Duration.ofSeconds(30);
    private static final Duration SENT_OUTBOX_RETENTION = Duration.ofHours(24);
    private static final int DEFAULT_MAX_OUTBOX_ATTEMPTS = 10;
    private static final int PROD_MAX_OUTBOX_ATTEMPTS = 120;
    private static final ObjectMapper DEFAULT_MAPPER = new ObjectMapper().registerModule(new JavaTimeModule());

    private final OutboxPort outbox;
    private final WebhookQueuePort queue;
    private final IdempotencyStorePort idempotencyStore;
    private final ObjectMapper objectMapper;
    private final int maxAttempts;
    private final Clock clock;

    public OutboxPublisher(OutboxPort outbox, WebhookQueuePort queue, Clock clock) {
        this(outbox, queue, null, new SimpleMeterRegistry(), DEFAULT_MAPPER, DEFAULT_MAX_OUTBOX_ATTEMPTS, clock);
    }

    public OutboxPublisher(OutboxPort outbox, WebhookQueuePort queue, MeterRegistry meterRegistry, Clock clock) {
        this(outbox, queue, null, meterRegistry, DEFAULT_MAPPER, DEFAULT_MAX_OUTBOX_ATTEMPTS, clock);
    }

    public OutboxPublisher(
            OutboxPort outbox,
            WebhookQueuePort queue,
            IdempotencyStorePort idempotencyStore,
            MeterRegistry meterRegistry,
            Clock clock) {
        this(outbox, queue, idempotencyStore, meterRegistry, DEFAULT_MAPPER, PROD_MAX_OUTBOX_ATTEMPTS, clock);
    }

    public OutboxPublisher(
            OutboxPort outbox,
            WebhookQueuePort queue,
            IdempotencyStorePort idempotencyStore,
            MeterRegistry meterRegistry,
            ObjectMapper objectMapper,
            int maxAttempts,
            Clock clock) {
        this.outbox = Objects.requireNonNull(outbox);
        this.queue = Objects.requireNonNull(queue);
        this.idempotencyStore = idempotencyStore;
        this.objectMapper = Objects.requireNonNull(objectMapper);
        if (maxAttempts <= 0) {
            throw new IllegalArgumentException("maxAttempts must be > 0");
        }
        this.maxAttempts = maxAttempts;
        this.clock = Objects.requireNonNull(clock);
        Objects.requireNonNull(meterRegistry);
        Gauge.builder("webhook.outbox.pending", outbox, o -> o.countByStatus("PENDING"))
                .register(meterRegistry);
        Gauge.builder("webhook.outbox.failed", outbox, o -> o.countByStatus("FAILED"))
                .register(meterRegistry);
    }

    @Scheduled(fixedDelayString = "${webhook.outbox.poll-interval-ms:100}")
    public int publishPendingBatch() {
        List<OutboxEntry> entries = outbox.claimBatch(20, LEASE_DURATION);
        int published = 0;
        for (OutboxEntry entry : entries) {
            try {
                WebhookEvent event = entry.event() != null
                        ? entry.event()
                        : objectMapper.readValue(entry.rawPayloadJson(), WebhookEvent.class);
                if (entry.destination() == Destination.DLQ) {
                    queue.enqueueDeadLetter(event);
                } else if (entry.delaySeconds() > 0) {
                    queue.enqueueDelayed(event, Duration.ofSeconds(entry.delaySeconds()));
                } else {
                    queue.enqueue(event);
                }
                if (outbox.markSent(entry.id(), entry.leaseToken())) {
                    published++;
                }
            } catch (JsonProcessingException | IllegalArgumentException ex) {
                if (outbox.markDead(entry.id(), entry.leaseToken())) {
                    log.error("Poison outbox entry {} (eventId={}); marked FAILED immediately",
                            entry.id(), entry.eventId(), ex);
                }
            } catch (RuntimeException ex) {
                boolean nonRetryableSqs = ex instanceof SqsException sqsEx
                        && sqsEx.statusCode() >= 400 && sqsEx.statusCode() < 500;
                if (nonRetryableSqs || entry.attempts() + 1 >= maxAttempts) {
                    if (outbox.markDead(entry.id(), entry.leaseToken())) {
                        log.error("Outbox entry {} (eventId={}) marked FAILED (nonRetryable={}, attempts={})",
                                entry.id(), entry.eventId(), nonRetryableSqs, entry.attempts() + 1, ex);
                    }
                } else {
                    long backoffSeconds = Math.min(60, 1L << Math.min(entry.attempts(), 6));
                    if (outbox.markFailed(entry.id(), entry.leaseToken(), clock.instant().plusSeconds(backoffSeconds))) {
                        log.warn("Failed to publish outbox entry {} (eventId={}); rescheduled in {}s",
                                entry.id(), entry.eventId(), backoffSeconds, ex);
                    }
                }
            }
        }
        return published;
    }

    @Scheduled(fixedDelayString = "${webhook.outbox.cleanup-interval-ms:3600000}")
    public void purgeStaleRecords() {
        int purgedOutbox = outbox.purgeSentOlderThan(clock.instant().minus(SENT_OUTBOX_RETENTION));
        int purgedIdempotency = idempotencyStore != null ? idempotencyStore.purgeExpired() : 0;
        if (purgedOutbox > 0 || purgedIdempotency > 0) {
            log.info("Purged {} sent outbox rows and {} expired idempotency rows", purgedOutbox, purgedIdempotency);
        }
    }
}
