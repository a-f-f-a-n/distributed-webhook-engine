package com.webhook.engine.resilience;

import java.time.Clock;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Lock-free per-key rate limiter implementing the Generic Cell Rate Algorithm (GCRA,
 * ITU-T I.371 / ATM Forum TM 4.0) with a single {@link AtomicLong} Theoretical Arrival Time
 * (TAT) per key instead of a synchronized token bucket.
 */
public class TokenBucketRateLimiter implements RateLimiter {

    private static final int MAX_TRACKED_BUCKETS = 10_000;
    private static final long IDLE_EVICT_MICROS = 300_000_000L;

    private final Clock clock;
    private final ConcurrentMap<String, AtomicLong> buckets = new ConcurrentHashMap<>();

    public TokenBucketRateLimiter(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    @Override
    public boolean tryAcquire(String key, int capacity, double refillPerSecond) {
        RateLimiter.validateArgs(key, capacity, refillPerSecond);
        long nowMicros = clock.millis() * 1_000L;
        double emissionD = 1_000_000.0 / refillPerSecond;
        long emissionMicros = Math.max(1L, Math.round(emissionD));
        long burstMicros = (long) Math.min(Long.MAX_VALUE / 4.0, Math.round(capacity * emissionD));

        AtomicLong tat = buckets.get(key);
        if (tat == null) {
            evictIfOversized(nowMicros);
            tat = buckets.computeIfAbsent(key, k -> new AtomicLong(nowMicros));
        }

        while (true) {
            long currentTat = tat.get();
            long base = Math.max(nowMicros, currentTat);
            long newTat = base + emissionMicros;
            if (newTat - nowMicros > burstMicros) {
                return false;
            }
            if (tat.compareAndSet(currentTat, newTat)) {
                return true;
            }
        }
    }

    private void evictIfOversized(long nowMicros) {
        if (buckets.size() < MAX_TRACKED_BUCKETS) {
            return;
        }
        long cutoff = nowMicros - IDLE_EVICT_MICROS;
        buckets.entrySet().removeIf(e -> e.getValue().get() < cutoff);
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
}
