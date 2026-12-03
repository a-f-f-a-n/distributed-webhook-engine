package com.webhook.engine.resilience;

import java.time.Clock;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Thread-safe, per-key token bucket rate limiter.
 */
public class TokenBucketRateLimiter {

    private final Clock clock;
    private final ConcurrentMap<String, Bucket> buckets = new ConcurrentHashMap<>();

    public TokenBucketRateLimiter() {
        this(Clock.systemUTC());
    }

    public TokenBucketRateLimiter(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    public boolean tryAcquire(String key, int capacity, double refillPerSecond) {
        Objects.requireNonNull(key, "key must not be null");
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be > 0");
        }
        if (refillPerSecond <= 0.0) {
            throw new IllegalArgumentException("refillPerSecond must be > 0");
        }
        Bucket bucket = buckets.computeIfAbsent(key, k -> new Bucket(capacity, clock.millis()));
        return bucket.tryConsume(capacity, refillPerSecond, clock.millis());
    }

    public double availableTokens(String key, int capacity, double refillPerSecond) {
        Bucket bucket = buckets.get(key);
        if (bucket == null) {
            return capacity;
        }
        return bucket.peekTokens(capacity, refillPerSecond, clock.millis());
    }

    private static final class Bucket {
        private double tokens;
        private long lastRefillMillis;

        Bucket(double initialTokens, long nowMillis) {
            this.tokens = initialTokens;
            this.lastRefillMillis = nowMillis;
        }

        synchronized boolean tryConsume(int capacity, double refillPerSecond, long nowMillis) {
            refill(capacity, refillPerSecond, nowMillis);
            if (tokens >= 1.0) {
                tokens -= 1.0;
                return true;
            }
            return false;
        }

        synchronized double peekTokens(int capacity, double refillPerSecond, long nowMillis) {
            refill(capacity, refillPerSecond, nowMillis);
            return tokens;
        }

        private void refill(int capacity, double refillPerSecond, long nowMillis) {
            if (nowMillis <= lastRefillMillis) {
                return;
            }
            double elapsedSeconds = (nowMillis - lastRefillMillis) / 1000.0;
            double added = elapsedSeconds * refillPerSecond;
            tokens = Math.min(capacity, tokens + added);
            lastRefillMillis = nowMillis;
        }
    }
}
