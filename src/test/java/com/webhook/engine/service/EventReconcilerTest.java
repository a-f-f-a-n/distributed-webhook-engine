package com.webhook.engine.service;

import com.webhook.engine.adapter.memory.InMemoryOutboxAdapter;
import com.webhook.engine.adapter.memory.InMemoryWebhookRepositoryAdapter;
import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.OutboxPort;
import com.webhook.engine.support.MutableClock;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventReconcilerTest {

    @Test
    void reenqueuesOverdueNonTerminalEventsWithoutBurningAttemptsAndAvoidsImmediateRepeat() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-08T12:00:00Z"));
        InMemoryWebhookRepositoryAdapter repository = new InMemoryWebhookRepositoryAdapter();
        InMemoryOutboxAdapter outbox = new InMemoryOutboxAdapter(clock, repository);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();

        WebhookEvent pending = new WebhookEvent(
                "evt-stuck-pending", "ep-1", "order.created", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null
        );
        WebhookEvent retry = new WebhookEvent(
                "evt-stuck-retry", "ep-1", "order.paid", "{}", Map.of(), 2,
                DeliveryStatus.RETRY_SCHEDULED, clock.instant(), clock.instant().plusSeconds(30), "HTTP 503"
        );
        repository.saveEvent(pending);
        repository.saveEvent(retry);

        clock.advance(Duration.ofMinutes(6));
        EventReconciler reconciler = new EventReconciler(
                repository, outbox, Duration.ofMinutes(5), Duration.ofHours(24), 100, registry, clock);

        assertEquals(2, reconciler.reconcileStuckEvents());
        assertEquals(2.0, registry.counter("webhook.reconciler.reenqueued").count());
        assertEquals(2, outbox.pendingCount());

        WebhookEvent recoveredPending = repository.findEventById("evt-stuck-pending").orElseThrow();
        WebhookEvent recoveredRetry = repository.findEventById("evt-stuck-retry").orElseThrow();
        assertEquals(1L, recoveredPending.version());
        assertEquals(0, recoveredPending.attemptCount());
        assertEquals(clock.instant(), recoveredPending.nextAttemptAt());
        assertEquals(1L, recoveredRetry.version());
        assertEquals(2, recoveredRetry.attemptCount());
        assertEquals(clock.instant(), recoveredRetry.nextAttemptAt());

        // Immediately running again finds nothing overdue
        assertEquals(0, reconciler.reconcileStuckEvents());
    }

    @Test
    void deadLettersExpiredStuckEventsAndSkipsActiveLeasesAndFutureRetries() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-08T12:00:00Z"));
        InMemoryWebhookRepositoryAdapter repository = new InMemoryWebhookRepositoryAdapter();
        InMemoryOutboxAdapter outbox = new InMemoryOutboxAdapter(clock, repository);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();

        Instant now = clock.instant();
        WebhookEvent expired = new WebhookEvent(
                "evt-expired", "ep-1", "order.old", "{}", Map.of(), 1,
                DeliveryStatus.RETRY_SCHEDULED, now.minus(Duration.ofHours(25)),
                now.minus(Duration.ofHours(24)), "HTTP 503"
        );
        WebhookEvent leased = new WebhookEvent(
                "evt-leased", "ep-1", "order.leased", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, now.minus(Duration.ofMinutes(10)), null, null
        );
        WebhookEvent futureRetry = new WebhookEvent(
                "evt-future", "ep-1", "order.future", "{}", Map.of(), 1,
                DeliveryStatus.RETRY_SCHEDULED, now.minus(Duration.ofMinutes(10)),
                now.plus(Duration.ofMinutes(10)), "HTTP 429"
        );
        WebhookEvent replayed = new WebhookEvent(
                "evt-replayed", "ep-1", "order.replayed", "{}", Map.of(), 3,
                DeliveryStatus.DEAD_LETTER, now.minus(Duration.ofHours(30)), null, "HTTP 500"
        ).withReplay(now);

        repository.saveEvent(expired);
        repository.saveEvent(leased);
        repository.saveEvent(futureRetry);
        repository.saveEvent(replayed);
        assertTrue(repository.tryClaimForDelivery(leased, now, now.plusSeconds(30)).isPresent());

        EventReconciler reconciler = new EventReconciler(
                repository, outbox, Duration.ofMinutes(5), Duration.ofHours(24), 100, registry, clock);

        assertEquals(1, reconciler.reconcileStuckEvents());
        assertEquals(1.0, registry.counter("webhook.reconciler.dead_letter").count());
        assertEquals(DeliveryStatus.DEAD_LETTER, repository.findEventById("evt-expired").orElseThrow().status());
        assertEquals(DeliveryStatus.PENDING, repository.findEventById("evt-leased").orElseThrow().status());
        assertEquals(DeliveryStatus.RETRY_SCHEDULED, repository.findEventById("evt-future").orElseThrow().status());
        assertEquals(DeliveryStatus.PENDING, repository.findEventById("evt-replayed").orElseThrow().status());

        var claimed = outbox.claimBatch(10, Duration.ofSeconds(30));
        assertEquals(1, claimed.size());
        assertEquals(OutboxPort.Destination.DLQ, claimed.getFirst().destination());
        assertEquals("evt-expired", claimed.getFirst().eventId());
    }
}
