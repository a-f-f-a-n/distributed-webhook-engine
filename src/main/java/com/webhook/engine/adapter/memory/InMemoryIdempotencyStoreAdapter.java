package com.webhook.engine.adapter.memory;

import com.webhook.engine.port.IdempotencyStorePort;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class InMemoryIdempotencyStoreAdapter implements IdempotencyStorePort {

    private record Entry(String fingerprint, String eventId, Instant expiresAt) {}

    private final Clock clock;
    private final ConcurrentMap<String, Entry> entries = new ConcurrentHashMap<>();

    public InMemoryIdempotencyStoreAdapter() {
        this(Clock.systemUTC());
    }

    public InMemoryIdempotencyStoreAdapter(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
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
}
