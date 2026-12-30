package com.webhook.engine.service;

import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.OutboxPort;
import com.webhook.engine.port.WebhookRepositoryPort;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Automated sweeper that recovers overdue non-terminal webhook events stranded without
 * an active lease or pending/failed outbox entry (for example, after queue retention expiry,
 * accidental purge, or SQS redrive diversion).
 */
public class EventReconciler {

    private static final Logger log = LoggerFactory.getLogger(EventReconciler.class);

    private final WebhookRepositoryPort repository;
    private final OutboxPort outbox;
    private final Duration staleAfter;
    private final Duration maxEventAge;
    private final int batchSize;
    private final Clock clock;
    private final Counter reenqueuedCounter;
    private final Counter deadLetterCounter;

    public EventReconciler(
            WebhookRepositoryPort repository,
            OutboxPort outbox,
            Duration staleAfter,
            Duration maxEventAge,
            int batchSize,
            MeterRegistry meterRegistry,
            Clock clock) {
        this.repository = Objects.requireNonNull(repository, "repository must not be null");
        this.outbox = Objects.requireNonNull(outbox, "outbox must not be null");
        this.staleAfter = Objects.requireNonNull(staleAfter, "staleAfter must not be null");
        this.maxEventAge = Objects.requireNonNull(maxEventAge, "maxEventAge must not be null");
        Objects.requireNonNull(meterRegistry, "meterRegistry must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        if (staleAfter.isZero() || staleAfter.isNegative()) {
            throw new IllegalArgumentException("staleAfter must be > 0");
        }
        if (maxEventAge.isZero() || maxEventAge.isNegative()) {
            throw new IllegalArgumentException("maxEventAge must be > 0");
        }
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be > 0");
        }
        this.batchSize = batchSize;
        this.reenqueuedCounter = Counter.builder("webhook.reconciler.reenqueued").register(meterRegistry);
        this.deadLetterCounter = Counter.builder("webhook.reconciler.dead_letter").register(meterRegistry);
    }

    @Scheduled(fixedDelayString = "${webhook.reconciler.poll-interval-ms:60000}")
    public int reconcileStuckEvents() {
        Instant now = clock.instant();
        Instant staleCutoff = now.minus(staleAfter);
        List<WebhookEvent> candidates = repository.findStaleNonTerminalEvents(staleCutoff, batchSize);
        int reconciled = 0;
        for (WebhookEvent event : candidates) {
            Duration age = Duration.between(event.generationStartedAt(), now);
            if (age.compareTo(maxEventAge) >= 0) {
                String reason = "Reconciler: max event age (" + maxEventAge.toHours() + "h) exceeded";
                WebhookEvent dead = event.withDeadLetter(event.attemptCount(), reason);
                if (repository.transitionAndOutbox(event, dead, OutboxPort.Destination.DLQ, 0, outbox)) {
                    deadLetterCounter.increment();
                    reconciled++;
                    log.warn("Reconciled expired event {} to DEAD_LETTER after {}h",
                            event.eventId(), age.toHours());
                }
            } else {
                WebhookEvent recovered = event.withReconcile(now);
                if (repository.transitionAndOutbox(event, recovered, OutboxPort.Destination.MAIN, 0, outbox)) {
                    reenqueuedCounter.increment();
                    reconciled++;
                    log.info("Re-enqueued stranded webhook event {} (status={}, attempts={})",
                            event.eventId(), event.status(), event.attemptCount());
                }
            }
        }
        return reconciled;
    }
}
