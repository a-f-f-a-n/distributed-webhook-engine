package com.webhook.engine.adapter.memory;

import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.WebhookQueuePort;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.DelayQueue;
import java.util.concurrent.Delayed;
import java.util.concurrent.TimeUnit;

public class InMemoryWebhookQueueAdapter implements WebhookQueuePort {

    private final DelayQueue<DelayedEvent> delayedQueue = new DelayQueue<>();
    private final Queue<WebhookEvent> deadLetterQueue = new ConcurrentLinkedQueue<>();

    @Override
    public void enqueue(WebhookEvent event) {
        delayedQueue.put(new DelayedEvent(event, Instant.now()));
    }

    @Override
    public void enqueueDelayed(WebhookEvent event, Duration delay) {
        delayedQueue.put(new DelayedEvent(event, Instant.now().plus(delay)));
    }

    @Override
    public void enqueueDeadLetter(WebhookEvent event) {
        deadLetterQueue.add(event);
    }

    @Override
    public List<WebhookEvent> poll(int maxMessages) {
        List<WebhookEvent> polled = new ArrayList<>();
        for (int i = 0; i < maxMessages; i++) {
            DelayedEvent next = delayedQueue.poll();
            if (next == null) {
                break;
            }
            polled.add(next.event());
        }
        return polled;
    }

    public List<WebhookEvent> deadLetters() {
        return List.copyOf(deadLetterQueue);
    }

    private record DelayedEvent(WebhookEvent event, Instant readyAt) implements Delayed {
        @Override
        public long getDelay(TimeUnit unit) {
            long millis = Duration.between(Instant.now(), readyAt).toMillis();
            return unit.convert(millis, TimeUnit.MILLISECONDS);
        }

        @Override
        public int compareTo(Delayed other) {
            return Long.compare(this.getDelay(TimeUnit.MILLISECONDS), other.getDelay(TimeUnit.MILLISECONDS));
        }
    }
}
