package com.webhook.engine.resilience;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Per-endpoint Circuit Breaker using a sliding-window ring buffer for failure-rate
 * detection and implementing CLOSED -> OPEN -> HALF_OPEN -> CLOSED transitions.
 */
public class CircuitBreaker {

    public enum State {
        CLOSED,
        OPEN,
        HALF_OPEN
    }

    private final int windowSize;
    private final double failureRateThreshold;
    private final int minimumCalls;
    private final Duration openDuration;
    private final int halfOpenSuccessThreshold;
    private final Clock clock;
    private final ConcurrentMap<String, EndpointCircuit> circuits = new ConcurrentHashMap<>();

    public CircuitBreaker(int failureThreshold, Duration openDuration, int halfOpenSuccessThreshold) {
        this(failureThreshold, openDuration, halfOpenSuccessThreshold, Clock.systemUTC());
    }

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
        if (failureRateThreshold <= 0.0 || failureRateThreshold > 1.0) {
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

    private static final int MAX_TRACKED_CIRCUITS = 10_000;

    public Duration getOpenDuration() {
        return openDuration;
    }

    public boolean allowRequest(String key) {
        Objects.requireNonNull(key, "key must not be null");
        evictIfOversized();
        return circuits.computeIfAbsent(key, k -> new EndpointCircuit(windowSize))
                .allow(clock.instant(), openDuration);
    }

    public void recordSuccess(String key) {
        Objects.requireNonNull(key, "key must not be null");
        circuits.computeIfAbsent(key, k -> new EndpointCircuit(windowSize))
                .onSuccess(halfOpenSuccessThreshold);
    }

    public void recordFailure(String key) {
        Objects.requireNonNull(key, "key must not be null");
        circuits.computeIfAbsent(key, k -> new EndpointCircuit(windowSize))
                .onFailure(minimumCalls, failureRateThreshold, clock.instant());
    }

    public void releaseProbe(String key) {
        Objects.requireNonNull(key, "key must not be null");
        EndpointCircuit circuit = circuits.get(key);
        if (circuit != null) {
            circuit.releaseHalfOpenProbe();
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

    private void evictIfOversized() {
        if (circuits.size() >= MAX_TRACKED_CIRCUITS) {
            circuits.entrySet().removeIf(e -> e.getValue().isIdleClosed());
        }
    }

    private static final class EndpointCircuit {
        private final SlidingWindowRingBuffer window;
        private State state = State.CLOSED;
        private int halfOpenSuccesses = 0;
        private int halfOpenInFlight = 0;
        private Instant openedAt = null;

        EndpointCircuit(int windowSize) {
            this.window = new SlidingWindowRingBuffer(windowSize);
        }

        synchronized boolean isIdleClosed() {
            return state == State.CLOSED && window.failureCount() == 0;
        }

        synchronized boolean allow(Instant now, Duration openDuration) {
            if (state == State.OPEN) {
                if (Duration.between(openedAt, now).compareTo(openDuration) >= 0) {
                    state = State.HALF_OPEN;
                    halfOpenSuccesses = 0;
                    halfOpenInFlight = 1;
                    return true;
                }
                return false;
            }
            if (state == State.HALF_OPEN) {
                if (halfOpenInFlight >= 1) {
                    return false;
                }
                halfOpenInFlight++;
                return true;
            }
            return true;
        }

        synchronized void onSuccess(int halfOpenSuccessThreshold) {
            if (state == State.HALF_OPEN) {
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
        }

        synchronized void onFailure(int minimumCalls, double failureRateThreshold, Instant now) {
            if (state == State.OPEN) {
                // Ignore late failures from requests started before circuit opened so recovery isn't pushed out
                return;
            }
            if (state == State.HALF_OPEN) {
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
        }

        synchronized void releaseHalfOpenProbe() {
            if (state == State.HALF_OPEN) {
                halfOpenInFlight = Math.max(0, halfOpenInFlight - 1);
            }
        }

        synchronized State currentState(Instant now, Duration openDuration) {
            if (state == State.OPEN && Duration.between(openedAt, now).compareTo(openDuration) >= 0) {
                state = State.HALF_OPEN;
                halfOpenSuccesses = 0;
            }
            return state;
        }

        synchronized double failureRate() {
            return window.failureRate();
        }
    }
}
