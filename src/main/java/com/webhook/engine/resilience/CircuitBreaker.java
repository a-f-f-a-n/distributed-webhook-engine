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

    private static final int MAX_TRACKED_CIRCUITS = 10_000;
    private static final Duration IDLE_EVICT_DURATION = Duration.ofMinutes(15);
    private final ThreadLocal<Long> currentThreadProbeGeneration = new ThreadLocal<>();

    public Duration getOpenDuration() {
        return openDuration;
    }

    public boolean allowRequest(String key) {
        Objects.requireNonNull(key, "key must not be null");
        Instant now = clock.instant();
        evictIfOversized(now);
        final boolean[] allowed = new boolean[1];
        final long[] probeGen = {-1L};
        circuits.compute(key, (k, existing) -> {
            EndpointCircuit c = existing != null ? existing : new EndpointCircuit(windowSize, now);
            allowed[0] = c.allow(now, openDuration);
            if (allowed[0] && c.state == State.HALF_OPEN) {
                probeGen[0] = c.probeGeneration;
            }
            return c;
        });
        if (probeGen[0] >= 0) {
            currentThreadProbeGeneration.set(probeGen[0]);
        } else if (allowed[0]) {
            currentThreadProbeGeneration.set(-1L);
        }
        return allowed[0];
    }

    public void recordSuccess(String key) {
        Objects.requireNonNull(key, "key must not be null");
        Instant now = clock.instant();
        Long probeGen = currentThreadProbeGeneration.get();
        evictIfOversized(now);
        final boolean[] closed = new boolean[1];
        circuits.compute(key, (k, existing) -> {
            EndpointCircuit c = existing != null ? existing : new EndpointCircuit(windowSize, now);
            c.onSuccess(halfOpenSuccessThreshold, now, probeGen);
            closed[0] = c.state == State.CLOSED;
            return c;
        });
        if (closed[0]) {
            currentThreadProbeGeneration.remove();
        }
    }

    public void recordFailure(String key) {
        Objects.requireNonNull(key, "key must not be null");
        Instant now = clock.instant();
        Long probeGen = currentThreadProbeGeneration.get();
        currentThreadProbeGeneration.remove();
        evictIfOversized(now);
        circuits.compute(key, (k, existing) -> {
            EndpointCircuit c = existing != null ? existing : new EndpointCircuit(windowSize, now);
            c.onFailure(minimumCalls, failureRateThreshold, now, probeGen);
            return c;
        });
    }

    public void releaseProbe(String key) {
        Objects.requireNonNull(key, "key must not be null");
        Long probeGen = currentThreadProbeGeneration.get();
        currentThreadProbeGeneration.remove();
        circuits.computeIfPresent(key, (k, circuit) -> {
            circuit.releaseHalfOpenProbe(probeGen);
            return circuit;
        });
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

    private void evictIfOversized(Instant now) {
        if (circuits.size() < MAX_TRACKED_CIRCUITS) {
            return;
        }
        Instant idleCutoff = now.minus(IDLE_EVICT_DURATION);
        circuits.entrySet().removeIf(e -> e.getValue().isIdleSince(idleCutoff));
        if (circuits.size() >= MAX_TRACKED_CIRCUITS) {
            int toRemove = circuits.size() - MAX_TRACKED_CIRCUITS + 1;
            var it = circuits.entrySet().iterator();
            while (it.hasNext() && toRemove > 0) {
                if (it.next().getValue().state == State.CLOSED) {
                    it.remove();
                    toRemove--;
                }
            }
        }
    }

    private static final class EndpointCircuit {
        private final SlidingWindowRingBuffer window;
        private State state = State.CLOSED;
        private int halfOpenSuccesses = 0;
        private int halfOpenInFlight = 0;
        private long probeGeneration = 0;
        private Instant openedAt = null;
        private Instant lastActivityAt;

        EndpointCircuit(int windowSize, Instant now) {
            this.window = new SlidingWindowRingBuffer(windowSize);
            this.lastActivityAt = now;
        }

        synchronized boolean isIdleSince(Instant cutoff) {
            return state == State.CLOSED && lastActivityAt.isBefore(cutoff);
        }

        synchronized boolean allow(Instant now, Duration openDuration) {
            lastActivityAt = now;
            if (state == State.OPEN) {
                if (Duration.between(openedAt, now).compareTo(openDuration) >= 0) {
                    state = State.HALF_OPEN;
                    halfOpenSuccesses = 0;
                    halfOpenInFlight = 1;
                    probeGeneration++;
                    return true;
                }
                return false;
            }
            if (state == State.HALF_OPEN) {
                if (halfOpenInFlight >= 1) {
                    return false;
                }
                halfOpenInFlight++;
                probeGeneration++;
                return true;
            }
            return true;
        }

        synchronized void onSuccess(int halfOpenSuccessThreshold, Instant now, Long callerProbeGen) {
            lastActivityAt = now;
            if (state == State.HALF_OPEN) {
                if (callerProbeGen != null && callerProbeGen != probeGeneration) {
                    return;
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
        }

        synchronized void onFailure(int minimumCalls, double failureRateThreshold, Instant now, Long callerProbeGen) {
            lastActivityAt = now;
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
        }

        synchronized void releaseHalfOpenProbe(Long callerProbeGen) {
            if (state == State.HALF_OPEN && (callerProbeGen == null || callerProbeGen == probeGeneration)) {
                halfOpenInFlight = Math.max(0, halfOpenInFlight - 1);
            }
        }

        synchronized State currentState(Instant now, Duration openDuration) {
            if (state == State.OPEN && Duration.between(openedAt, now).compareTo(openDuration) >= 0) {
                return State.HALF_OPEN;
            }
            return state;
        }

        synchronized double failureRate() {
            return window.failureRate();
        }
    }
}
