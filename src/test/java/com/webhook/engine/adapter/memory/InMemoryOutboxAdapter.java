package com.webhook.engine.adapter.memory;

import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.OutboxPort;
import com.webhook.engine.port.WebhookRepositoryPort;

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
        String leaseToken;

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
    private final WebhookRepositoryPort repository;

    public InMemoryOutboxAdapter() {
        this(Clock.systemUTC(), null);
    }

    public InMemoryOutboxAdapter(Clock clock) {
        this(clock, null);
    }

    public InMemoryOutboxAdapter(Clock clock, WebhookRepositoryPort repository) {
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.repository = repository;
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
            e.leaseToken = java.util.UUID.randomUUID().toString();
            claimed.add(new OutboxEntry(e.id, e.event.eventId(), e.destination, e.delaySeconds, e.event, e.attempts, e.leaseToken));
        }
        return claimed;
    }

    @Override
    public synchronized void markSent(long outboxId) {
        RecordEntry e = store.get(outboxId);
        if (e != null) {
            e.sent = true;
            e.lockedUntil = null;
            e.leaseToken = null;
        }
    }

    @Override
    public synchronized boolean markSent(long outboxId, String leaseToken) {
        RecordEntry e = store.get(outboxId);
        if (e == null || !Objects.equals(e.leaseToken, leaseToken)) {
            return false;
        }
        e.sent = true;
        e.lockedUntil = null;
        e.leaseToken = null;
        return true;
    }

    @Override
    public synchronized void markFailed(long outboxId, Instant nextAvailableAt) {
        RecordEntry e = store.get(outboxId);
        if (e != null) {
            e.attempts++;
            e.availableAt = nextAvailableAt;
            e.lockedUntil = null;
            e.leaseToken = null;
        }
    }

    @Override
    public synchronized boolean markFailed(long outboxId, String leaseToken, Instant nextAvailableAt) {
        RecordEntry e = store.get(outboxId);
        if (e == null || !Objects.equals(e.leaseToken, leaseToken)) {
            return false;
        }
        e.attempts++;
        e.availableAt = nextAvailableAt;
        e.lockedUntil = null;
        e.leaseToken = null;
        return true;
    }

    @Override
    public synchronized void markDead(long outboxId) {
        RecordEntry e = store.get(outboxId);
        if (e != null) {
            e.sent = true;
            e.dead = true;
            e.lockedUntil = null;
            e.leaseToken = null;
        }
    }

    @Override
    public synchronized boolean markDead(long outboxId, String leaseToken) {
        RecordEntry e = store.get(outboxId);
        if (e == null || !Objects.equals(e.leaseToken, leaseToken)) {
            return false;
        }
        e.sent = true;
        e.dead = true;
        e.lockedUntil = null;
        e.leaseToken = null;
        return true;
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
    public synchronized int replayFailedOutbox(String tenantId) {
        Instant now = clock.instant();
        int replayed = 0;
        for (RecordEntry e : store.values()) {
            if (e.dead && belongsToTenant(e, tenantId)) {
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

    @Override
    public synchronized long countByStatus(String status, String tenantId) {
        return switch (status) {
            case "PENDING" -> store.values().stream().filter(e -> !e.sent && !e.dead && belongsToTenant(e, tenantId)).count();
            case "FAILED" -> store.values().stream().filter(e -> e.dead && belongsToTenant(e, tenantId)).count();
            case "SENT" -> store.values().stream().filter(e -> e.sent && !e.dead && belongsToTenant(e, tenantId)).count();
            default -> 0L;
        };
    }

    private boolean belongsToTenant(RecordEntry entry, String tenantId) {
        if (repository == null || tenantId == null || entry.event == null) {
            return false;
        }
        return repository.findEndpointById(entry.event.endpointId())
                .map(ep -> tenantId.equals(ep.tenantId()))
                .orElse(false);
    }

    @Override
    public synchronized int purgeSentOlderThan(Instant cutoff) {
        int before = store.size();
        store.entrySet().removeIf(e -> e.getValue().sent && !e.getValue().dead && e.getValue().availableAt.isBefore(cutoff));
        return Math.max(0, before - store.size());
    }

    public synchronized int pendingCount() {
        return (int) store.values().stream().filter(e -> !e.sent).count();
    }
}
