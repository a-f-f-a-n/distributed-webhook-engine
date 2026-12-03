package com.webhook.engine.port;

import java.time.Duration;

public interface IdempotencyStorePort {

    /**
     * Attempts to claim an idempotency key for {@code ttl}.
     *
     * @return {@code true} if claimed (first time seen or expired), {@code false} if duplicate.
     */
    boolean tryAcquire(String idempotencyKey, Duration ttl);
}
