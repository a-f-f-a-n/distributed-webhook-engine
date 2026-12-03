package com.webhook.engine.resilience;

/**
 * Fixed-capacity circular buffer tracking the last {@code capacity} boolean outcomes
 * (true = failure, false = success) in O(1) time and O(capacity) space.
 */
public class SlidingWindowRingBuffer {

    private final boolean[] failures;
    private int index = 0;
    private int count = 0;
    private int failureCount = 0;

    public SlidingWindowRingBuffer(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be > 0");
        }
        this.failures = new boolean[capacity];
    }

    public void record(boolean isFailure) {
        if (count == failures.length) {
            if (failures[index]) {
                failureCount--;
            }
        } else {
            count++;
        }
        failures[index] = isFailure;
        if (isFailure) {
            failureCount++;
        }
        index = (index + 1) % failures.length;
    }

    public void reset() {
        for (int i = 0; i < failures.length; i++) {
            failures[i] = false;
        }
        index = 0;
        count = 0;
        failureCount = 0;
    }

    public int count() {
        return count;
    }

    public int failureCount() {
        return failureCount;
    }

    public double failureRate() {
        return count == 0 ? 0.0 : (double) failureCount / count;
    }
}
