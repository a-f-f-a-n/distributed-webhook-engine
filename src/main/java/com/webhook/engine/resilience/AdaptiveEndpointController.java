package com.webhook.engine.resilience;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Per-endpoint adaptive controller combining:
 * <ul>
 *   <li>TCP Vegas delay-based concurrency control (Brakmo &amp; Peterson, SIGCOMM 1994)</li>
 *   <li>Client-side Adaptive Token Bucket pacing on HTTP 429 feedback (arXiv:2510.04516)</li>
 * </ul>
 * Backed by a bounded {@link SieveCache}.
 */
public final class AdaptiveEndpointController {

    private static final int MAX_TRACKED_ENDPOINTS = 10_000;
    private static final double ALPHA = 2.0;
    private static final double BETA = 4.0;
    private static final int MIN_RTT_DECAY_SAMPLES = 100;
    private static final double MIN_RTT_DECAY_FACTOR = 1.05;
    private static final double MIN_RATE_SCALE = 0.1;
    private static final double RATE_DECREASE_FACTOR = 0.5;
    private static final double RATE_RECOVERY_STEP = 0.1;

    private final int initialLimit;
    private final int minLimit;
    private final int maxLimit;
    private final SieveCache<String, EndpointState> states = new SieveCache<>(MAX_TRACKED_ENDPOINTS);

    public AdaptiveEndpointController(int initialLimit, int minLimit, int maxLimit) {
        if (minLimit <= 0 || initialLimit < minLimit || maxLimit < initialLimit) {
            throw new IllegalArgumentException("Expected 0 < minLimit <= initialLimit <= maxLimit");
        }
        this.initialLimit = initialLimit;
        this.minLimit = minLimit;
        this.maxLimit = maxLimit;
    }

    public boolean tryAcquireSlot(String endpointId) {
        EndpointState state = getState(endpointId);
        while (true) {
            int current = state.inFlight.get();
            if (current >= state.concurrencyLimit) {
                return false;
            }
            if (state.inFlight.compareAndSet(current, current + 1)) {
                return true;
            }
        }
    }

    public void releaseSlot(String endpointId) {
        Objects.requireNonNull(endpointId, "endpointId must not be null");
        EndpointState state = states.get(endpointId);
        if (state != null) {
            state.inFlight.updateAndGet(v -> Math.max(0, v - 1));
        }
    }

    public void recordLatency(String endpointId, long rttNanos, boolean droppedOrTimeout) {
        EndpointState state = getState(endpointId);
        long safeRtt = Math.max(1L, rttNanos);
        state.lock.lock();
        try {
            int limit = state.concurrencyLimit;
            if (droppedOrTimeout) {
                if (limit > minLimit) {
                    state.concurrencyLimit = limit - 1;
                }
                return;
            }
            state.samplesSinceDecay++;
            if (state.minRttNanos == Long.MAX_VALUE || safeRtt < state.minRttNanos) {
                state.minRttNanos = safeRtt;
            } else if (state.samplesSinceDecay >= MIN_RTT_DECAY_SAMPLES) {
                state.minRttNanos = Math.min(safeRtt, Math.round(state.minRttNanos * MIN_RTT_DECAY_FACTOR));
                state.samplesSinceDecay = 0;
            }
            double queueSize = limit * (1.0 - (double) state.minRttNanos / Math.max(state.minRttNanos, safeRtt));
            if (queueSize > BETA) {
                if (limit > minLimit) {
                    state.concurrencyLimit = limit - 1;
                }
            } else if (queueSize < ALPHA && state.inFlight.get() >= Math.max(1, limit / 2)) {
                if (limit < maxLimit) {
                    state.concurrencyLimit = limit + 1;
                }
            }
        } finally {
            state.lock.unlock();
        }
    }

    public double effectiveRate(String endpointId, double configuredRate) {
        Objects.requireNonNull(endpointId, "endpointId must not be null");
        EndpointState state = states.get(endpointId);
        double scale = state != null ? state.rateScale : 1.0;
        return Math.max(MIN_RATE_SCALE, configuredRate * scale);
    }

    public void recordReceiver429(String endpointId) {
        EndpointState state = getState(endpointId);
        state.lock.lock();
        try {
            state.rateScale = Math.max(MIN_RATE_SCALE, state.rateScale * RATE_DECREASE_FACTOR);
        } finally {
            state.lock.unlock();
        }
    }

    public void recordReceiverSuccess(String endpointId) {
        EndpointState state = getState(endpointId);
        state.lock.lock();
        try {
            if (state.rateScale < 1.0) {
                state.rateScale = Math.min(1.0, state.rateScale + RATE_RECOVERY_STEP);
            }
        } finally {
            state.lock.unlock();
        }
    }

    public int currentConcurrencyLimit(String endpointId) {
        Objects.requireNonNull(endpointId, "endpointId must not be null");
        EndpointState state = states.get(endpointId);
        return state != null ? state.concurrencyLimit : initialLimit;
    }

    private EndpointState getState(String endpointId) {
        Objects.requireNonNull(endpointId, "endpointId must not be null");
        return states.getOrCreate(endpointId, () -> new EndpointState(initialLimit));
    }

    private static final class EndpointState {
        final AtomicInteger inFlight = new AtomicInteger(0);
        final ReentrantLock lock = new ReentrantLock();
        volatile int concurrencyLimit;
        long minRttNanos = Long.MAX_VALUE;
        int samplesSinceDecay;
        volatile double rateScale = 1.0;

        EndpointState(int initialLimit) {
            this.concurrencyLimit = initialLimit;
        }
    }
}
