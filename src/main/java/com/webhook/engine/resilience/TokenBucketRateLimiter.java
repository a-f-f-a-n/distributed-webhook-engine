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
        RateLimiter.validateArgs(key, capacity, refillPerSecond);
        long nowMillis = clock.millis();
        evictIfOversized(nowMillis);
        final boolean[] acquired = new boolean[1];
        buckets.compute(key, (k, existing) -> {
            Bucket bucket = existing != null ? existing : new Bucket(capacity, nowMillis);
            acquired[0] = bucket.tryConsume(capacity, refillPerSecond, nowMillis);
            return bucket;
        });
        return acquired[0];
    }

    private void evictIfOversized(long nowMillis) {
        if (buckets.size() < MAX_TRACKED_BUCKETS) {
            return;
        }
        long cutoff = nowMillis - IDLE_EVICT_MS;
        buckets.entrySet().removeIf(e -> e.getValue().isIdleSince(cutoff));
        if (buckets.size() >= MAX_TRACKED_BUCKETS) {
            int toRemove = buckets.size() - MAX_TRACKED_BUCKETS + 1;
            var it = buckets.keySet().iterator();
            while (it.hasNext() && toRemove > 0) {
                it.next();
                it.remove();
                toRemove--;
            }
        }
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
