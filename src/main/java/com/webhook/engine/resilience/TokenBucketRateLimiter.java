package com.webhook.engine.resilience;

import java.time.Clock;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Lock-free per-key rate limiter implementing the Generic Cell Rate Algorithm (GCRA,
 * ITU-T I.371 / ATM Forum TM 4.0) with a single {@link AtomicLong} Theoretical Arrival Time
 * (TAT) per key stored in a bounded {@link SieveCache}.
 */
public class TokenBucketRateLimiter implements RateLimiter {

    private static final int MAX_TRACKED_BUCKETS = 10_000;

    private final Clock clock;
    private final SieveCache<String, AtomicLong> buckets = new SieveCache<>(MAX_TRACKED_BUCKETS);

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

        AtomicLong tat = buckets.getOrCreate(key, () -> new AtomicLong(nowMicros));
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
}
