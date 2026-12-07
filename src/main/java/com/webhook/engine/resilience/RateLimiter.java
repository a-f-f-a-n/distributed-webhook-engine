package com.webhook.engine.resilience;

/**
 * Per-key token bucket rate limiter abstraction supporting local and distributed backends.
 */
public interface RateLimiter {

    boolean tryAcquire(String key, int capacity, double refillPerSecond);
}
