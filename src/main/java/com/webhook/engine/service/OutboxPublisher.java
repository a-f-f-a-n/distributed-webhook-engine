package com.webhook.engine.service;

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
    private static final int MAX_OUTBOX_ATTEMPTS = 10;

    private final OutboxPort outbox;
    private final WebhookQueuePort queue;
    private final IdempotencyStorePort idempotencyStore;
    private final Clock clock;

    public OutboxPublisher(OutboxPort outbox, WebhookQueuePort queue, Clock clock) {
        this(outbox, queue, null, new SimpleMeterRegistry(), clock);
    }

    public OutboxPublisher(OutboxPort outbox, WebhookQueuePort queue, MeterRegistry meterRegistry, Clock clock) {
        this(outbox, queue, null, meterRegistry, clock);
    }

    public OutboxPublisher(
            OutboxPort outbox,
            WebhookQueuePort queue,
            IdempotencyStorePort idempotencyStore,
            MeterRegistry meterRegistry,
            Clock clock) {
        this.outbox = Objects.requireNonNull(outbox);
        this.queue = Objects.requireNonNull(queue);
        this.idempotencyStore = idempotencyStore;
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
                if (entry.destination() == Destination.DLQ) {
                    queue.enqueueDeadLetter(entry.event());
                } else if (entry.delaySeconds() > 0) {
                    queue.enqueueDelayed(entry.event(), Duration.ofSeconds(entry.delaySeconds()));
                } else {
                    queue.enqueue(entry.event());
                }
                if (outbox.markSent(entry.id(), entry.leaseToken())) {
                    published++;
                }
            } catch (RuntimeException ex) {
                if (entry.attempts() + 1 >= MAX_OUTBOX_ATTEMPTS) {
                    if (outbox.markDead(entry.id(), entry.leaseToken())) {
                        log.error("Outbox entry {} (eventId={}) exceeded {} attempts; marked FAILED",
                                entry.id(), entry.eventId(), MAX_OUTBOX_ATTEMPTS, ex);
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
