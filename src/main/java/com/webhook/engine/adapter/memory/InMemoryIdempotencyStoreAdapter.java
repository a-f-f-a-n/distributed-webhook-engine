package com.webhook.engine.adapter.memory;

import com.webhook.engine.port.IdempotencyStorePort;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;

public class InMemoryIdempotencyStoreAdapter implements IdempotencyStorePort {

    private static final int DEFAULT_MAX_ENTRIES = 50_000;

    private record Key(String tenantId, String idempotencyKey) {}

    private record Entry(String fingerprint, String eventId, Instant expiresAt) {}

    private final Clock clock;
    private final int maxEntries;
    private final ConcurrentMap<Key, Entry> entries = new ConcurrentHashMap<>();

    public InMemoryIdempotencyStoreAdapter() {
        this(Clock.systemUTC(), DEFAULT_MAX_ENTRIES);
    }

    public InMemoryIdempotencyStoreAdapter(Clock clock) {
        this(clock, DEFAULT_MAX_ENTRIES);
    }

    public InMemoryIdempotencyStoreAdapter(Clock clock, int maxEntries) {
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        if (maxEntries <= 0) {
            throw new IllegalArgumentException("maxEntries must be > 0");
        }
        this.maxEntries = maxEntries;
    }

    @Override
    public AcquireResult tryAcquire(
            String tenantId,
            String idempotencyKey,
            String requestFingerprint,
            String eventId,
            Duration ttl) {
        Objects.requireNonNull(tenantId, "tenantId must not be null");
        Objects.requireNonNull(idempotencyKey, "idempotencyKey must not be null");
        Objects.requireNonNull(requestFingerprint, "requestFingerprint must not be null");
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(ttl, "ttl must not be null");

        Instant now = clock.instant();
        Instant expiresAt = now.plus(ttl);
        Key compositeKey = new Key(tenantId, idempotencyKey);

        final AcquireResult[] result = new AcquireResult[1];
        entries.compute(compositeKey, (k, existing) -> {
            if (existing == null || !existing.expiresAt().isAfter(now)) {
                result[0] = AcquireResult.acquired();
                return new Entry(requestFingerprint, eventId, expiresAt);
            }
            if (existing.fingerprint().equals(requestFingerprint)) {
                result[0] = AcquireResult.replay(existing.eventId());
            } else {
                result[0] = AcquireResult.conflict();
            }
            return existing;
        });

        if (result[0].outcome() == Outcome.ACQUIRED && entries.size() > maxEntries) {
            evictExpiredOrOldest(now, compositeKey);
        }
        return result[0];
    }

    @Override
    public int purgeExpired() {
        Instant now = clock.instant();
        AtomicInteger removed = new AtomicInteger();
        entries.entrySet().removeIf(e -> {
            if (!e.getValue().expiresAt().isAfter(now)) {
                removed.incrementAndGet();
                return true;
            }
            return false;
        });
        return removed.get();
    }

    public int size() {
        return entries.size();
    }

    private void evictExpiredOrOldest(Instant now, Key justInserted) {
        entries.entrySet().removeIf(e -> !e.getValue().expiresAt().isAfter(now));
        while (entries.size() > maxEntries) {
            var oldest = entries.entrySet().stream()
                    .filter(e -> !e.getKey().equals(justInserted))
                    .min(Comparator.comparing(e -> e.getValue().expiresAt()))
                    .map(Map.Entry::getKey);
            if (oldest.isEmpty()) {
                break;
            }
            entries.remove(oldest.get());
        }
    }
}
