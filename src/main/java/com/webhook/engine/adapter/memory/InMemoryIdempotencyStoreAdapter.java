package com.webhook.engine.adapter.memory;

import com.webhook.engine.port.IdempotencyStorePort;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class InMemoryIdempotencyStoreAdapter implements IdempotencyStorePort {

    private final Clock clock;
    private final ConcurrentMap<String, Instant> entries = new ConcurrentHashMap<>();

    public InMemoryIdempotencyStoreAdapter() {
        this(Clock.systemUTC());
    }

    public InMemoryIdempotencyStoreAdapter(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    @Override
    public boolean tryAcquire(String idempotencyKey, Duration ttl) {
        Objects.requireNonNull(idempotencyKey, "idempotencyKey must not be null");
        Objects.requireNonNull(ttl, "ttl must not be null");
        Instant now = clock.instant();
        Instant expiresAt = now.plus(ttl);

        final boolean[] acquired = {false};
        entries.compute(idempotencyKey, (k, existingExpiry) -> {
            if (existingExpiry == null || !existingExpiry.isAfter(now)) {
                acquired[0] = true;
                return expiresAt;
            }
            return existingExpiry;
        });
        return acquired[0];
    }
}
