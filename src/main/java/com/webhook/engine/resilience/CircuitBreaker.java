package com.webhook.engine.resilience;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Per-endpoint Circuit Breaker implementing CLOSED -> OPEN -> HALF_OPEN -> CLOSED transitions.
 */
public class CircuitBreaker {

    public enum State {
        CLOSED,
        OPEN,
        HALF_OPEN
    }

    private final int failureThreshold;
    private final Duration openDuration;
    private final int halfOpenSuccessThreshold;
    private final Clock clock;
    private final ConcurrentMap<String, EndpointCircuit> circuits = new ConcurrentHashMap<>();

    public CircuitBreaker(int failureThreshold, Duration openDuration, int halfOpenSuccessThreshold) {
        this(failureThreshold, openDuration, halfOpenSuccessThreshold, Clock.systemUTC());
    }

    public CircuitBreaker(int failureThreshold, Duration openDuration, int halfOpenSuccessThreshold, Clock clock) {
        if (failureThreshold <= 0) {
            throw new IllegalArgumentException("failureThreshold must be > 0");
        }
        Objects.requireNonNull(openDuration, "openDuration must not be null");
        if (openDuration.isNegative() || openDuration.isZero()) {
            throw new IllegalArgumentException("openDuration must be > 0");
        }
        if (halfOpenSuccessThreshold <= 0) {
            throw new IllegalArgumentException("halfOpenSuccessThreshold must be > 0");
        }
        this.failureThreshold = failureThreshold;
        this.openDuration = openDuration;
        this.halfOpenSuccessThreshold = halfOpenSuccessThreshold;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    public boolean allowRequest(String key) {
        Objects.requireNonNull(key, "key must not be null");
        return circuits.computeIfAbsent(key, k -> new EndpointCircuit()).allow(clock.instant(), openDuration);
    }

    public void recordSuccess(String key) {
        Objects.requireNonNull(key, "key must not be null");
        circuits.computeIfAbsent(key, k -> new EndpointCircuit()).onSuccess(halfOpenSuccessThreshold);
    }

    public void recordFailure(String key) {
        Objects.requireNonNull(key, "key must not be null");
        circuits.computeIfAbsent(key, k -> new EndpointCircuit()).onFailure(failureThreshold, clock.instant());
    }

    public State getState(String key) {
        EndpointCircuit circuit = circuits.get(key);
        if (circuit == null) {
            return State.CLOSED;
        }
        return circuit.currentState(clock.instant(), openDuration);
    }

    private static final class EndpointCircuit {
        private State state = State.CLOSED;
        private int consecutiveFailures = 0;
        private int halfOpenSuccesses = 0;
        private Instant openedAt = null;

        synchronized boolean allow(Instant now, Duration openDuration) {
            if (state == State.OPEN) {
                if (Duration.between(openedAt, now).compareTo(openDuration) >= 0) {
                    state = State.HALF_OPEN;
                    halfOpenSuccesses = 0;
                    return true;
                }
                return false;
            }
            return true;
        }

        synchronized void onSuccess(int halfOpenSuccessThreshold) {
            if (state == State.HALF_OPEN) {
                halfOpenSuccesses++;
                if (halfOpenSuccesses >= halfOpenSuccessThreshold) {
                    state = State.CLOSED;
                    consecutiveFailures = 0;
                    halfOpenSuccesses = 0;
                    openedAt = null;
                }
            } else {
                consecutiveFailures = 0;
            }
        }

        synchronized void onFailure(int failureThreshold, Instant now) {
            if (state == State.HALF_OPEN) {
                state = State.OPEN;
                openedAt = now;
                halfOpenSuccesses = 0;
                return;
            }
            consecutiveFailures++;
            if (consecutiveFailures >= failureThreshold) {
                state = State.OPEN;
                openedAt = now;
            }
        }

        synchronized State currentState(Instant now, Duration openDuration) {
            if (state == State.OPEN && Duration.between(openedAt, now).compareTo(openDuration) >= 0) {
                state = State.HALF_OPEN;
                halfOpenSuccesses = 0;
            }
            return state;
        }
    }
}
