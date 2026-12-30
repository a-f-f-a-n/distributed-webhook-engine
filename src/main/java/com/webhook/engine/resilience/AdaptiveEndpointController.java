package com.webhook.engine.resilience;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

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
    private static final double DEFAULT_RTT_EWMA_ALPHA = 0.2;

    private final int initialLimit;
    private final int minLimit;
    private final int maxLimit;
    private final boolean adaptiveEnabled;
    private final double rttEwmaAlpha;
    private final SieveCache<String, EndpointState> states = new SieveCache<>(MAX_TRACKED_ENDPOINTS);
    private final Counter slotRejectedCounter;
    private final Counter vegasIncreaseCounter;
    private final Counter vegasDecreaseLatencyCounter;
    private final Counter vegasDecreaseFailureCounter;

    public AdaptiveEndpointController(int initialLimit, int minLimit, int maxLimit) {
        this(initialLimit, minLimit, maxLimit, true, DEFAULT_RTT_EWMA_ALPHA, new SimpleMeterRegistry());
    }

    public AdaptiveEndpointController(int initialLimit, int minLimit, int maxLimit, MeterRegistry meterRegistry) {
        this(initialLimit, minLimit, maxLimit, true, DEFAULT_RTT_EWMA_ALPHA, meterRegistry);
    }

    public AdaptiveEndpointController(
            int initialLimit,
            int minLimit,
            int maxLimit,
            boolean adaptiveEnabled,
            double rttEwmaAlpha,
            MeterRegistry meterRegistry) {
        if (minLimit <= 0 || initialLimit < minLimit || maxLimit < initialLimit) {
            throw new IllegalArgumentException("Expected 0 < minLimit <= initialLimit <= maxLimit");
        }
        if (!(rttEwmaAlpha > 0.0 && rttEwmaAlpha <= 1.0)) {
            throw new IllegalArgumentException("rttEwmaAlpha must be in (0.0, 1.0]");
        }
        Objects.requireNonNull(meterRegistry, "meterRegistry must not be null");
        this.initialLimit = initialLimit;
        this.minLimit = minLimit;
        this.maxLimit = maxLimit;
        this.adaptiveEnabled = adaptiveEnabled;
        this.rttEwmaAlpha = rttEwmaAlpha;
        this.slotRejectedCounter = Counter.builder("webhook.delivery.endpoint_slot.rejected")
                .register(meterRegistry);
        this.vegasIncreaseCounter = Counter.builder("webhook.delivery.vegas.increase")
                .register(meterRegistry);
        this.vegasDecreaseLatencyCounter = Counter.builder("webhook.delivery.vegas.decrease.latency")
                .register(meterRegistry);
        this.vegasDecreaseFailureCounter = Counter.builder("webhook.delivery.vegas.decrease.failure")
                .register(meterRegistry);
        Gauge.builder("webhook.delivery.vegas.min_concurrency_limit", this,
                AdaptiveEndpointController::minObservedConcurrencyLimit)
                .register(meterRegistry);
        Gauge.builder("webhook.delivery.vegas.avg_concurrency_limit", this,
                AdaptiveEndpointController::avgObservedConcurrencyLimit)
                .register(meterRegistry);
    }

    public boolean tryAcquireSlot(String endpointId) {
        EndpointState state = getState(endpointId);
        while (true) {
            int current = state.inFlight.get();
            if (current >= state.concurrencyLimit) {
                slotRejectedCounter.increment();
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
        if (!adaptiveEnabled) {
            return;
        }
        EndpointState state = getState(endpointId);
        long safeRtt = Math.max(1L, rttNanos);
        state.lock.lock();
        try {
            int limit = state.concurrencyLimit;
            if (droppedOrTimeout) {
                if (limit > minLimit) {
                    state.concurrencyLimit = limit - 1;
                    vegasDecreaseFailureCounter.increment();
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
            if (state.smoothedRttNanos == 0.0) {
                state.smoothedRttNanos = safeRtt;
            } else {
                state.smoothedRttNanos = rttEwmaAlpha * safeRtt + (1.0 - rttEwmaAlpha) * state.smoothedRttNanos;
            }
            double queueSize = limit * (1.0 - (double) state.minRttNanos / Math.max(state.minRttNanos, state.smoothedRttNanos));
            if (queueSize > BETA) {
                if (limit > minLimit) {
                    state.concurrencyLimit = limit - 1;
                    vegasDecreaseLatencyCounter.increment();
                }
            } else if (queueSize < ALPHA && state.inFlight.get() >= Math.max(1, limit / 2)) {
                if (limit < maxLimit) {
                    state.concurrencyLimit = limit + 1;
                    vegasIncreaseCounter.increment();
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

    public double minObservedConcurrencyLimit() {
        int[] min = {Integer.MAX_VALUE};
        int[] count = {0};
        states.forEachValue(state -> {
            int limit = state.concurrencyLimit;
            if (limit < min[0]) {
                min[0] = limit;
            }
            count[0]++;
        });
        return count[0] == 0 ? initialLimit : min[0];
    }

    public double avgObservedConcurrencyLimit() {
        long[] sum = {0L};
        int[] count = {0};
        states.forEachValue(state -> {
            sum[0] += state.concurrencyLimit;
            count[0]++;
        });
        return count[0] == 0 ? initialLimit : (double) sum[0] / count[0];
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
        double smoothedRttNanos = 0.0;
        int samplesSinceDecay;
        volatile double rateScale = 1.0;

        EndpointState(int initialLimit) {
            this.concurrencyLimit = initialLimit;
        }
    }
}
