package com.webhook.engine.resilience;

import com.webhook.engine.support.MutableClock;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TokenBucketRateLimiterTest {

    @Test
    void enforcesBurstCapacityAndRefillsOverTime() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-02T12:00:00Z"));
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(clock);

        // Capacity = 3, refill = 2 tokens/sec
        assertTrue(limiter.tryAcquire("ep-1", 3, 2.0));
        assertTrue(limiter.tryAcquire("ep-1", 3, 2.0));
        assertTrue(limiter.tryAcquire("ep-1", 3, 2.0));
        assertFalse(limiter.tryAcquire("ep-1", 3, 2.0));

        // Different endpoint key has its own independent bucket
        assertTrue(limiter.tryAcquire("ep-2", 3, 2.0));

        // Advance 500ms -> +1.0 token for ep-1
        clock.advance(Duration.ofMillis(500));
        assertTrue(limiter.tryAcquire("ep-1", 3, 2.0));
        assertFalse(limiter.tryAcquire("ep-1", 3, 2.0));

        // Advance 5 seconds -> capped at capacity 3
        clock.advance(Duration.ofSeconds(5));
        assertTrue(limiter.tryAcquire("ep-1", 3, 2.0));
        assertTrue(limiter.tryAcquire("ep-1", 3, 2.0));
        assertTrue(limiter.tryAcquire("ep-1", 3, 2.0));
        assertFalse(limiter.tryAcquire("ep-1", 3, 2.0));
    }

    @Test
    void enforcesExactCapacityUnderVirtualThreadContention() throws Exception {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-02T12:00:00Z"));
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(clock);
        int capacity = 20;
        int threads = 16;
        int attemptsPerThread = 5;
        java.util.concurrent.CountDownLatch start = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.atomic.AtomicInteger granted = new java.util.concurrent.atomic.AtomicInteger();
        java.util.List<Thread> workers = new java.util.ArrayList<>();
        for (int i = 0; i < threads; i++) {
            workers.add(Thread.ofVirtual().start(() -> {
                try {
                    start.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                for (int j = 0; j < attemptsPerThread; j++) {
                    if (limiter.tryAcquire("ep-hot", capacity, 10.0)) {
                        granted.incrementAndGet();
                    }
                }
            }));
        }
        start.countDown();
        for (Thread t : workers) {
            t.join(5_000L);
        }
        org.junit.jupiter.api.Assertions.assertEquals(capacity, granted.get());
    }
}
