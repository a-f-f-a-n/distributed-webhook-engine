package com.webhook.engine.resilience;

import java.util.Objects;

/**
 * Per-key token bucket rate limiter abstraction supporting local and distributed backends.
 */
public interface RateLimiter {

    boolean tryAcquire(String key, int capacity, double refillPerSecond);

    static void validateArgs(String key, int capacity, double refillPerSecond) {
        Objects.requireNonNull(key, "key must not be null");
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be > 0");
        }
        if (!Double.isFinite(refillPerSecond) || refillPerSecond <= 0.0) {
            throw new IllegalArgumentException("refillPerSecond must be > 0");
        }
    }
}
