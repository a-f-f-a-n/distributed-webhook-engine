package com.webhook.engine.port;

import java.time.Duration;

public interface IdempotencyStorePort {

    enum Outcome {
        ACQUIRED,
        REPLAY,
        CONFLICT
    }

    record AcquireResult(Outcome outcome, String existingEventId) {
        public static AcquireResult acquired() {
            return new AcquireResult(Outcome.ACQUIRED, null);
        }

        public static AcquireResult replay(String existingEventId) {
            return new AcquireResult(Outcome.REPLAY, existingEventId);
        }

        public static AcquireResult conflict() {
            return new AcquireResult(Outcome.CONFLICT, null);
        }
    }

    /**
     * Legacy key-only acquisition (defaults to global tenant and empty fingerprint).
     */
    default boolean tryAcquire(String idempotencyKey, Duration ttl) {
        return tryAcquire("default", idempotencyKey, "", idempotencyKey, ttl).outcome() == Outcome.ACQUIRED;
    }

    /**
     * Tenant-scoped, fingerprint-aware idempotency check.
     */
    AcquireResult tryAcquire(
            String tenantId,
            String idempotencyKey,
            String requestFingerprint,
            String eventId,
            Duration ttl
    );

    default int purgeExpired() {
        return 0;
    }
}
