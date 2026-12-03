package com.webhook.engine.adapter.memory;

import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.OutboxPort;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

public class InMemoryOutboxAdapter implements OutboxPort {

    private static final class RecordEntry {
        final long id;
        final Destination destination;
        final int delaySeconds;
        final WebhookEvent event;
        boolean sent = false;
        boolean dead = false;
        int attempts = 0;
        Instant availableAt;
        Instant lockedUntil;

        RecordEntry(long id, Destination destination, int delaySeconds, WebhookEvent event, Instant availableAt) {
            this.id = id;
            this.destination = destination;
            this.delaySeconds = delaySeconds;
            this.event = event;
            this.availableAt = availableAt;
        }
    }

    private final AtomicLong seq = new AtomicLong(1);
    private final ConcurrentMap<Long, RecordEntry> store = new ConcurrentHashMap<>();
    private final Clock clock;

    public InMemoryOutboxAdapter() {
        this(Clock.systemUTC());
    }

    public InMemoryOutboxAdapter(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    @Override
    public void append(Destination destination, int delaySeconds, WebhookEvent event) {
        long id = seq.getAndIncrement();
        store.put(id, new RecordEntry(id, destination, delaySeconds, event, clock.instant()));
    }

    @Override
    public synchronized List<OutboxEntry> claimBatch(int limit, Duration leaseDuration) {
        Instant now = clock.instant();
        List<RecordEntry> ready = store.values().stream()
                .filter(e -> !e.sent)
                .filter(e -> !e.availableAt.isAfter(now))
                .filter(e -> e.lockedUntil == null || !e.lockedUntil.isAfter(now))
                .sorted(Comparator.comparingLong(e -> e.id))
                .limit(limit)
                .toList();

        List<OutboxEntry> claimed = new ArrayList<>(ready.size());
        Instant leaseExpiry = now.plus(leaseDuration);
        for (RecordEntry e : ready) {
            e.lockedUntil = leaseExpiry;
            claimed.add(new OutboxEntry(e.id, e.event.eventId(), e.destination, e.delaySeconds, e.event, e.attempts));
        }
        return claimed;
    }

    @Override
    public synchronized void markSent(long outboxId) {
        RecordEntry e = store.get(outboxId);
        if (e != null) {
            e.sent = true;
            e.lockedUntil = null;
        }
    }

    @Override
    public synchronized void markFailed(long outboxId, Instant nextAvailableAt) {
        RecordEntry e = store.get(outboxId);
        if (e != null) {
            e.attempts++;
            e.availableAt = nextAvailableAt;
            e.lockedUntil = null;
        }
    }

    @Override
    public synchronized void markDead(long outboxId) {
        RecordEntry e = store.get(outboxId);
        if (e != null) {
            e.sent = true;
            e.dead = true;
            e.lockedUntil = null;
        }
    }

    @Override
    public synchronized int replayFailedOutbox() {
        Instant now = clock.instant();
        int replayed = 0;
        for (RecordEntry e : store.values()) {
            if (e.dead) {
                e.dead = false;
                e.sent = false;
                e.attempts = 0;
                e.availableAt = now;
                e.lockedUntil = null;
                replayed++;
            }
        }
        return replayed;
    }

    @Override
    public synchronized long countByStatus(String status) {
        return switch (status) {
            case "PENDING" -> store.values().stream().filter(e -> !e.sent && !e.dead).count();
            case "FAILED" -> store.values().stream().filter(e -> e.dead).count();
            case "SENT" -> store.values().stream().filter(e -> e.sent && !e.dead).count();
            default -> 0L;
        };
    }

    public synchronized int pendingCount() {
        return (int) store.values().stream().filter(e -> !e.sent).count();
    }
}
