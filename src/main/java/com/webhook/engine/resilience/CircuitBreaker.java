package com.webhook.engine.resilience;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Per-endpoint Circuit Breaker using a sliding-window ring buffer for failure-rate
 * detection and implementing CLOSED -> OPEN -> HALF_OPEN -> CLOSED transitions.
 * Tracked circuits are bounded by a {@link SieveCache} preferring eviction of CLOSED circuits.
 */
public class CircuitBreaker {

    public enum State {
        CLOSED,
        OPEN,
        HALF_OPEN
    }

    private static final int MAX_TRACKED_CIRCUITS = 10_000;

    private final int windowSize;
    private final double failureRateThreshold;
    private final int minimumCalls;
    private final Duration openDuration;
    private final int halfOpenSuccessThreshold;
    private final Clock clock;
    private final SieveCache<String, EndpointCircuit> circuits =
            new SieveCache<>(MAX_TRACKED_CIRCUITS, EndpointCircuit::isClosed);
    private final ThreadLocal<Long> currentThreadProbeGeneration = new ThreadLocal<>();

    public CircuitBreaker(int failureThreshold, Duration openDuration, int halfOpenSuccessThreshold, Clock clock) {
        this(failureThreshold, 1.0, failureThreshold, openDuration, halfOpenSuccessThreshold, clock);
    }

    public CircuitBreaker(
            int windowSize,
            double failureRateThreshold,
            int minimumCalls,
            Duration openDuration,
            int halfOpenSuccessThreshold,
            Clock clock) {
        if (windowSize <= 0) {
            throw new IllegalArgumentException("windowSize must be > 0");
        }
        if (Double.isNaN(failureRateThreshold) || failureRateThreshold <= 0.0 || failureRateThreshold > 1.0) {
            throw new IllegalArgumentException("failureRateThreshold must be in (0.0, 1.0]");
        }
        if (minimumCalls <= 0 || minimumCalls > windowSize) {
            throw new IllegalArgumentException("minimumCalls must be in [1, windowSize]");
        }
        Objects.requireNonNull(openDuration, "openDuration must not be null");
        if (openDuration.isNegative() || openDuration.isZero()) {
            throw new IllegalArgumentException("openDuration must be > 0");
        }
        if (halfOpenSuccessThreshold <= 0) {
            throw new IllegalArgumentException("halfOpenSuccessThreshold must be > 0");
        }
        this.windowSize = windowSize;
        this.failureRateThreshold = failureRateThreshold;
        this.minimumCalls = minimumCalls;
        this.openDuration = openDuration;
        this.halfOpenSuccessThreshold = halfOpenSuccessThreshold;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    public Duration getOpenDuration() {
        return openDuration;
    }

    public boolean allowRequest(String key) {
        Objects.requireNonNull(key, "key must not be null");
        Instant now = clock.instant();
        EndpointCircuit c = circuits.getOrCreate(key, () -> new EndpointCircuit(windowSize));
        long probeGen = c.allow(now, openDuration);
        if (probeGen >= 0) {
            currentThreadProbeGeneration.set(probeGen);
            return true;
        }
        if (probeGen == EndpointCircuit.ALLOWED_CLOSED) {
            currentThreadProbeGeneration.set(-1L);
            return true;
        }
        return false;
    }

    public void recordSuccess(String key) {
        Objects.requireNonNull(key, "key must not be null");
        Long probeGen = currentThreadProbeGeneration.get();
        EndpointCircuit c = circuits.getOrCreate(key, () -> new EndpointCircuit(windowSize));
        boolean closed = c.onSuccess(halfOpenSuccessThreshold, probeGen);
        if (closed) {
            currentThreadProbeGeneration.remove();
        }
    }

    public void recordFailure(String key) {
        Objects.requireNonNull(key, "key must not be null");
        Instant now = clock.instant();
        Long probeGen = currentThreadProbeGeneration.get();
        currentThreadProbeGeneration.remove();
        EndpointCircuit c = circuits.getOrCreate(key, () -> new EndpointCircuit(windowSize));
        c.onFailure(minimumCalls, failureRateThreshold, now, probeGen);
    }

    public void releaseProbe(String key) {
        Objects.requireNonNull(key, "key must not be null");
        Long probeGen = currentThreadProbeGeneration.get();
        currentThreadProbeGeneration.remove();
        EndpointCircuit circuit = circuits.get(key);
        if (circuit != null) {
            circuit.releaseHalfOpenProbe(probeGen);
        }
    }

    public State getState(String key) {
        EndpointCircuit circuit = circuits.get(key);
        if (circuit == null) {
            return State.CLOSED;
        }
        return circuit.currentState(clock.instant(), openDuration);
    }

    public double getFailureRate(String key) {
        EndpointCircuit circuit = circuits.get(key);
        return circuit == null ? 0.0 : circuit.failureRate();
    }

    private static final class EndpointCircuit {
        static final long DENIED = -2L;
        static final long ALLOWED_CLOSED = -1L;

        private final ReentrantLock lock = new ReentrantLock();
        private final SlidingWindowRingBuffer window;
        private State state = State.CLOSED;
        private int halfOpenSuccesses = 0;
        private int halfOpenInFlight = 0;
        private long probeGeneration = 0;
        private Instant openedAt = null;

        EndpointCircuit(int windowSize) {
            this.window = new SlidingWindowRingBuffer(windowSize);
        }

        boolean isClosed() {
            lock.lock();
            try {
                return state == State.CLOSED;
            } finally {
                lock.unlock();
            }
        }

        long allow(Instant now, Duration openDuration) {
            lock.lock();
            try {
                if (state == State.OPEN) {
                    if (Duration.between(openedAt, now).compareTo(openDuration) >= 0) {
                        state = State.HALF_OPEN;
                        halfOpenSuccesses = 0;
                        halfOpenInFlight = 1;
                        probeGeneration++;
                        return probeGeneration;
                    }
                    return DENIED;
                }
                if (state == State.HALF_OPEN) {
                    if (halfOpenInFlight >= 1) {
                        return DENIED;
                    }
                    halfOpenInFlight++;
                    probeGeneration++;
                    return probeGeneration;
                }
                return ALLOWED_CLOSED;
            } finally {
                lock.unlock();
            }
        }

        boolean onSuccess(int halfOpenSuccessThreshold, Long callerProbeGen) {
            lock.lock();
            try {
                if (state == State.HALF_OPEN) {
                    if (callerProbeGen != null && callerProbeGen != probeGeneration) {
                        return false;
                    }
                    halfOpenInFlight = Math.max(0, halfOpenInFlight - 1);
                    halfOpenSuccesses++;
                    if (halfOpenSuccesses >= halfOpenSuccessThreshold) {
                        state = State.CLOSED;
                        halfOpenSuccesses = 0;
                        halfOpenInFlight = 0;
                        openedAt = null;
                        window.reset();
                    }
                } else if (state == State.CLOSED) {
                    window.record(false);
                }
                return state == State.CLOSED;
            } finally {
                lock.unlock();
            }
        }

        void onFailure(int minimumCalls, double failureRateThreshold, Instant now, Long callerProbeGen) {
            lock.lock();
            try {
                if (state == State.OPEN) {
                    // Ignore late failures from requests started before circuit opened so recovery isn't pushed out
                    return;
                }
                if (state == State.HALF_OPEN) {
                    if (callerProbeGen != null && callerProbeGen != probeGeneration) {
                        return;
                    }
                    state = State.OPEN;
                    openedAt = now;
                    halfOpenSuccesses = 0;
                    halfOpenInFlight = 0;
                    return;
                }
                window.record(true);
                if (window.count() >= minimumCalls && window.failureRate() >= failureRateThreshold) {
                    state = State.OPEN;
                    openedAt = now;
                }
            } finally {
                lock.unlock();
            }
        }

        void releaseHalfOpenProbe(Long callerProbeGen) {
            lock.lock();
            try {
                if (state == State.HALF_OPEN && (callerProbeGen == null || callerProbeGen == probeGeneration)) {
                    halfOpenInFlight = Math.max(0, halfOpenInFlight - 1);
                }
            } finally {
                lock.unlock();
            }
        }

        State currentState(Instant now, Duration openDuration) {
            lock.lock();
            try {
                if (state == State.OPEN && Duration.between(openedAt, now).compareTo(openDuration) >= 0) {
                    return State.HALF_OPEN;
                }
                return state;
            } finally {
                lock.unlock();
            }
        }

        double failureRate() {
            lock.lock();
            try {
                return window.failureRate();
            } finally {
                lock.unlock();
            }
        }
    }
}
