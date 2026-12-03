package com.webhook.engine.resilience;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SlidingWindowRingBufferTest {

    @Test
    void tracksFailureRateOverSlidingCapacity() {
        SlidingWindowRingBuffer buffer = new SlidingWindowRingBuffer(4);

        buffer.record(true);   // [T] -> 1/1 = 1.0
        buffer.record(false);  // [T, F] -> 1/2 = 0.5
        buffer.record(true);   // [T, F, T] -> 2/3
        buffer.record(false);  // [T, F, T, F] -> 2/4 = 0.5
        assertEquals(4, buffer.count());
        assertEquals(0.5, buffer.failureRate(), 1e-6);

        // Overwrites oldest (true) with false -> [F, F, T, F] = 1/4 = 0.25
        buffer.record(false);
        assertEquals(4, buffer.count());
        assertEquals(1, buffer.failureCount());
        assertEquals(0.25, buffer.failureRate(), 1e-6);

        buffer.reset();
        assertEquals(0, buffer.count());
        assertEquals(0.0, buffer.failureRate(), 1e-6);
    }
}
