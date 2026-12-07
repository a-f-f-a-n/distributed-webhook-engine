package com.webhook.engine.resilience;

import java.time.Clock;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Thread-safe, per-key token bucket rate limiter.
 */
public class TokenBucketRateLimiter implements RateLimiter {

    private static final int MAX_TRACKED_BUCKETS = 10_000;
    private static final long IDLE_EVICT_MS = 300_000L;

    private final Clock clock;
    private final ConcurrentMap<String, Bucket> buckets = new ConcurrentHashMap<>();

    public TokenBucketRateLimiter() {
        this(Clock.systemUTC());
    }

    public TokenBucketRateLimiter(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    @Override
    public boolean tryAcquire(String key, int capacity, double refillPerSecond) {
        Objects.requireNonNull(key, "key must not be null");
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be > 0");
        }
        if (refillPerSecond <= 0.0) {
            throw new IllegalArgumentException("refillPerSecond must be > 0");
        }
        long nowMillis = clock.millis();
        if (buckets.size() >= MAX_TRACKED_BUCKETS) {
            buckets.entrySet().removeIf(e -> e.getValue().isIdleSince(nowMillis - IDLE_EVICT_MS));
        }
        Bucket bucket = buckets.computeIfAbsent(key, k -> new Bucket(capacity, nowMillis));
        return bucket.tryConsume(capacity, refillPerSecond, nowMillis);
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

        synchronized boolean isIdleSince(long cutoffMillis) {
            return lastRefillMillis < cutoffMillis;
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
