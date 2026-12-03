package com.webhook.engine.adapter.memory;

import com.webhook.engine.port.IdempotencyStorePort;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class InMemoryIdempotencyStoreAdapter implements IdempotencyStorePort {

    private static final int DEFAULT_MAX_ENTRIES = 50_000;

    private record Entry(String fingerprint, String eventId, Instant expiresAt) {}

    private final Clock clock;
    private final int maxEntries;
    private final ConcurrentMap<String, Entry> entries = new ConcurrentHashMap<>();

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
        if (entries.size() >= maxEntries) {
            evictExpiredOrOldest(now);
        }

        Instant expiresAt = now.plus(ttl);
        String compositeKey = tenantId + "::" + idempotencyKey;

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
        return result[0];
    }

    @Override
    public int purgeExpired() {
        Instant now = clock.instant();
        int before = entries.size();
        entries.entrySet().removeIf(e -> !e.getValue().expiresAt().isAfter(now));
        return Math.max(0, before - entries.size());
    }

    public int size() {
        return entries.size();
    }

    private void evictExpiredOrOldest(Instant now) {
        entries.entrySet().removeIf(e -> !e.getValue().expiresAt().isAfter(now));
        if (entries.size() >= maxEntries) {
            int toRemove = entries.size() - maxEntries + 1;
            var it = entries.keySet().iterator();
            while (it.hasNext() && toRemove > 0) {
                it.next();
                it.remove();
                toRemove--;
            }
        }
    }
}
