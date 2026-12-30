package com.webhook.engine.adapter.memory;

import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.WebhookQueuePort;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.PriorityBlockingQueue;

/**
 * In-memory queue with visibility-timeout leases so unacknowledged messages
 * automatically become visible again for redelivery.
 */
public class InMemoryWebhookQueueAdapter implements WebhookQueuePort {

    private final PriorityBlockingQueue<ScheduledEvent> queue = new PriorityBlockingQueue<>();
    private final ConcurrentMap<String, InFlightMessage> inFlight = new ConcurrentHashMap<>();
    private final Queue<WebhookEvent> deadLetterQueue = new ConcurrentLinkedQueue<>();
    private final Clock clock;
    private final Duration visibilityTimeout;

    public InMemoryWebhookQueueAdapter() {
        this(Clock.systemUTC(), Duration.ofSeconds(30));
    }

    public InMemoryWebhookQueueAdapter(Clock clock) {
        this(clock, Duration.ofSeconds(30));
    }

    public InMemoryWebhookQueueAdapter(Clock clock, Duration visibilityTimeout) {
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.visibilityTimeout = Objects.requireNonNull(visibilityTimeout, "visibilityTimeout must not be null");
    }

    @Override
    public void enqueue(WebhookEvent event) {
        queue.put(new ScheduledEvent(event, clock.instant()));
    }

    @Override
    public void enqueueDelayed(WebhookEvent event, Duration delay) {
        queue.put(new ScheduledEvent(event, clock.instant().plus(delay)));
    }

    @Override
    public void enqueueDeadLetter(WebhookEvent event) {
        deadLetterQueue.add(event);
    }

    @Override
    public List<QueueMessage> poll(int maxMessages) {
        Instant now = clock.instant();
        reclaimExpiredInFlight(now);

        List<QueueMessage> polled = new ArrayList<>();
        while (polled.size() < maxMessages) {
            ScheduledEvent head = queue.peek();
            if (head == null || head.readyAt().isAfter(now)) {
                break;
            }
            ScheduledEvent next = queue.poll();
            if (next == null) {
                break;
            }
            if (next.readyAt().isAfter(now)) {
                queue.put(next);
                break;
            }
            String receiptHandle = UUID.randomUUID().toString();
            inFlight.put(receiptHandle, new InFlightMessage(next.event(), now.plus(visibilityTimeout)));
            polled.add(new QueueMessage(receiptHandle, next.event()));
        }
        return polled;
    }

    @Override
    public void acknowledge(String receiptHandle) {
        if (receiptHandle != null) {
            inFlight.remove(receiptHandle);
        }
    }

    public int inFlightCount() {
        return inFlight.size();
    }

    public List<WebhookEvent> deadLetters() {
        return List.copyOf(deadLetterQueue);
    }

    private void reclaimExpiredInFlight(Instant now) {
        for (var entry : inFlight.entrySet()) {
            if (!entry.getValue().visibleAt().isAfter(now)) {
                if (inFlight.remove(entry.getKey(), entry.getValue())) {
                    queue.put(new ScheduledEvent(entry.getValue().event(), now));
                }
            }
        }
    }

    private record InFlightMessage(WebhookEvent event, Instant visibleAt) {
    }

    private record ScheduledEvent(WebhookEvent event, Instant readyAt) implements Comparable<ScheduledEvent> {
        @Override
        public int compareTo(ScheduledEvent other) {
            return this.readyAt.compareTo(other.readyAt);
        }
    }
}
