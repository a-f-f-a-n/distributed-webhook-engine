package com.webhook.engine.adapter.memory;

import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.WebhookQueuePort.QueueMessage;
import com.webhook.engine.support.MutableClock;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InMemoryWebhookQueueAdapterTest {

    @Test
    void reclaimsUnacknowledgedMessagesAfterVisibilityTimeout() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-03T12:00:00Z"));
        InMemoryWebhookQueueAdapter queue = new InMemoryWebhookQueueAdapter(clock, Duration.ofSeconds(30));

        WebhookEvent event = new WebhookEvent(
                "evt-1", "ep-1", "ping", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null
        );
        queue.enqueue(event);

        // Polled, now in-flight -> second immediate poll returns empty
        List<QueueMessage> firstPoll = queue.poll(10);
        assertEquals(1, firstPoll.size());
        assertEquals(1, queue.inFlightCount());
        assertTrue(queue.poll(10).isEmpty());

        // Advance past 30s visibility timeout without acknowledging -> reclaimed for redelivery
        clock.advance(Duration.ofSeconds(31));
        List<QueueMessage> secondPoll = queue.poll(10);
        assertEquals(1, secondPoll.size());
        assertEquals("evt-1", secondPoll.getFirst().event().eventId());

        // Acknowledge removes from in-flight permanently
        queue.acknowledge(secondPoll.getFirst().receiptHandle());
        assertEquals(0, queue.inFlightCount());
        clock.advance(Duration.ofSeconds(60));
        assertTrue(queue.poll(10).isEmpty());
    }
}
