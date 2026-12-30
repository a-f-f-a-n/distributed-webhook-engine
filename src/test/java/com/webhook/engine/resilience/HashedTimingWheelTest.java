package com.webhook.engine.resilience;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HashedTimingWheelTest {

    @Test
    void firesScheduledTaskAndSupportsMultiRoundDelays() throws Exception {
        try (HashedTimingWheel wheel = new HashedTimingWheel(10, 4, "test-wheel-rounds")) {
            CountDownLatch fired = new CountDownLatch(1);
            long start = System.nanoTime();
            wheel.schedule(fired::countDown, 90L);
            assertTrue(fired.await(1, TimeUnit.SECONDS));
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue(elapsedMs >= 75L, "Expected delay >= ~90ms, got " + elapsedMs + "ms");
        }
    }

    @Test
    void cancelsTaskBeforeFiringOnlyOnce() throws Exception {
        try (HashedTimingWheel wheel = new HashedTimingWheel(10, 16, "test-wheel-cancel")) {
            AtomicInteger executions = new AtomicInteger();
            HashedTimingWheel.Timeout timeout = wheel.schedule(executions::incrementAndGet, 100L);
            assertTrue(timeout.cancel());
            assertFalse(timeout.cancel());

            CountDownLatch sentinel = new CountDownLatch(1);
            wheel.schedule(sentinel::countDown, 140L);
            assertTrue(sentinel.await(1, TimeUnit.SECONDS));
            assertEquals(0, executions.get());
        }
    }

    @Test
    void handlesConcurrentScheduleAndCancelAcrossVirtualThreads() throws Exception {
        try (HashedTimingWheel wheel = new HashedTimingWheel(10, 32, "test-wheel-concurrent")) {
            int threads = 32;
            AtomicInteger firedCancelled = new AtomicInteger();
            CountDownLatch firedKeep = new CountDownLatch(threads);
            List<Thread> workers = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                Thread t = Thread.ofVirtual().start(() -> {
                    HashedTimingWheel.Timeout cancelled = wheel.schedule(firedCancelled::incrementAndGet, 120L);
                    assertTrue(cancelled.cancel());
                    wheel.schedule(firedKeep::countDown, 30L);
                });
                workers.add(t);
            }
            for (Thread t : workers) {
                t.join(2_000L);
            }
            assertTrue(firedKeep.await(2, TimeUnit.SECONDS));
            assertEquals(0, firedCancelled.get());
        }
    }

    @Test
    void rejectsNewSchedulesAfterClose() {
        HashedTimingWheel wheel = new HashedTimingWheel(10, 8, "test-wheel-close");
        wheel.close();
        AtomicInteger runs = new AtomicInteger();
        HashedTimingWheel.Timeout timeout = wheel.schedule(runs::incrementAndGet, 10L);
        assertFalse(timeout.cancel());
        assertEquals(0, runs.get());
    }
}
