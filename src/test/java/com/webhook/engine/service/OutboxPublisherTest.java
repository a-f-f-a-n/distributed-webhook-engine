package com.webhook.engine.service;

import com.webhook.engine.adapter.memory.InMemoryOutboxAdapter;
import com.webhook.engine.adapter.memory.InMemoryWebhookQueueAdapter;
import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.OutboxPort.Destination;
import com.webhook.engine.port.WebhookQueuePort;
import com.webhook.engine.support.MutableClock;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;

class OutboxPublisherTest {

    @Test
    void retainsPendingOutboxEntryOnQueueOutageAndRecoversWhenQueueRestored() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-03T12:00:00Z"));
        InMemoryOutboxAdapter outbox = new InMemoryOutboxAdapter(clock);
        InMemoryWebhookQueueAdapter delegateQueue = new InMemoryWebhookQueueAdapter(clock);
        AtomicBoolean outage = new AtomicBoolean(true);

        WebhookQueuePort flakyQueue = new WebhookQueuePort() {
            @Override public void enqueue(WebhookEvent event) {
                if (outage.get()) throw new RuntimeException("SQS unavailable");
                delegateQueue.enqueue(event);
            }
            @Override public void enqueueDelayed(WebhookEvent event, Duration delay) { delegateQueue.enqueueDelayed(event, delay); }
            @Override public void enqueueDeadLetter(WebhookEvent event) { delegateQueue.enqueueDeadLetter(event); }
            @Override public List<QueueMessage> poll(int maxMessages) { return delegateQueue.poll(maxMessages); }
            @Override public void acknowledge(String receiptHandle) { delegateQueue.acknowledge(receiptHandle); }
        };

        OutboxPublisher publisher = new OutboxPublisher(outbox, flakyQueue, clock);
        WebhookEvent event = new WebhookEvent(
                "evt-outbox-1", "ep-1", "order.created", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null
        );
        outbox.append(Destination.MAIN, 0, event);

        // First publish fails during SQS outage -> remains pending
        assertEquals(0, publisher.publishPendingBatch());
        assertEquals(1, outbox.pendingCount());

        // Restore SQS and advance past 1s backoff -> published & marked SENT
        outage.set(false);
        clock.advance(Duration.ofSeconds(2));
        assertEquals(1, publisher.publishPendingBatch());
        assertEquals(0, outbox.pendingCount());
        assertEquals(1, delegateQueue.poll(10).size());
    }

    @Test
    void marksOutboxEntryDeadAfterMaxAttempts() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-03T12:00:00Z"));
        InMemoryOutboxAdapter outbox = new InMemoryOutboxAdapter(clock);
        WebhookQueuePort brokenQueue = new WebhookQueuePort() {
            @Override public void enqueue(WebhookEvent event) { throw new RuntimeException("permanent error"); }
            @Override public void enqueueDelayed(WebhookEvent event, Duration delay) {}
            @Override public void enqueueDeadLetter(WebhookEvent event) {}
            @Override public List<QueueMessage> poll(int maxMessages) { return List.of(); }
            @Override public void acknowledge(String receiptHandle) {}
        };

        OutboxPublisher publisher = new OutboxPublisher(outbox, brokenQueue, clock);
        outbox.append(Destination.MAIN, 0, new WebhookEvent(
                "evt-dead-outbox", "ep-1", "ping", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null
        ));

        for (int i = 0; i < 10; i++) {
            publisher.publishPendingBatch();
            clock.advance(Duration.ofSeconds(120));
        }
        assertEquals(0, outbox.pendingCount());
        assertEquals(1L, outbox.countByStatus("FAILED"));
        assertEquals(1, outbox.replayFailedOutbox());
        assertEquals(0L, outbox.countByStatus("FAILED"));
        assertEquals(1L, outbox.countByStatus("PENDING"));
    }

    @Test
    void rejectsStaleOutboxLeaseTokenAfterLeaseExpiryAndReclaim() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-03T12:00:00Z"));
        InMemoryOutboxAdapter outbox = new InMemoryOutboxAdapter(clock);
        outbox.append(Destination.MAIN, 0, new WebhookEvent(
                "evt-lease-fence", "ep-1", "ping", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null
        ));

        var worker1 = outbox.claimBatch(10, Duration.ofSeconds(30)).getFirst();
        clock.advance(Duration.ofSeconds(31));
        var worker2 = outbox.claimBatch(10, Duration.ofSeconds(30)).getFirst();

        org.junit.jupiter.api.Assertions.assertFalse(outbox.markSent(worker1.id(), worker1.leaseToken()));
        org.junit.jupiter.api.Assertions.assertFalse(outbox.markFailed(worker1.id(), worker1.leaseToken(), clock.instant().plusSeconds(5)));
        org.junit.jupiter.api.Assertions.assertFalse(outbox.markDead(worker1.id(), worker1.leaseToken()));
        org.junit.jupiter.api.Assertions.assertTrue(outbox.markSent(worker2.id(), worker2.leaseToken()));
    }
}
