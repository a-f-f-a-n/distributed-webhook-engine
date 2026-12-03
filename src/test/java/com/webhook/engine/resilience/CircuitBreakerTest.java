package com.webhook.engine.resilience;

import com.webhook.engine.resilience.CircuitBreaker.State;
import com.webhook.engine.support.MutableClock;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CircuitBreakerTest {

    @Test
    void transitionsThroughClosedOpenHalfOpenAndBackToClosed() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-02T12:00:00Z"));
        CircuitBreaker cb = new CircuitBreaker(3, Duration.ofSeconds(30), 2, clock);

        assertEquals(State.CLOSED, cb.getState("ep-1"));
        assertTrue(cb.allowRequest("ep-1"));

        cb.recordFailure("ep-1");
        cb.recordFailure("ep-1");
        assertEquals(State.CLOSED, cb.getState("ep-1"));

        // 3rd consecutive failure trips circuit OPEN
        cb.recordFailure("ep-1");
        assertEquals(State.OPEN, cb.getState("ep-1"));
        assertFalse(cb.allowRequest("ep-1"));

        // After openDuration elapses, transitions to HALF_OPEN
        clock.advance(Duration.ofSeconds(30));
        assertTrue(cb.allowRequest("ep-1"));
        assertEquals(State.HALF_OPEN, cb.getState("ep-1"));

        // Needs 2 successes in HALF_OPEN to close
        cb.recordSuccess("ep-1");
        assertEquals(State.HALF_OPEN, cb.getState("ep-1"));
        cb.recordSuccess("ep-1");
        assertEquals(State.CLOSED, cb.getState("ep-1"));
    }

    @Test
    void reopensIfHalfOpenProbeFails() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-02T12:00:00Z"));
        CircuitBreaker cb = new CircuitBreaker(1, Duration.ofSeconds(10), 1, clock);

        cb.recordFailure("ep-1");
        assertEquals(State.OPEN, cb.getState("ep-1"));

        clock.advance(Duration.ofSeconds(10));
        assertTrue(cb.allowRequest("ep-1"));
        assertEquals(State.HALF_OPEN, cb.getState("ep-1"));

        cb.recordFailure("ep-1");
        assertEquals(State.OPEN, cb.getState("ep-1"));
        assertFalse(cb.allowRequest("ep-1"));
    }

    @Test
    void tripsOnSlidingWindowFailureRateEvenWithInterleavedSuccesses() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-02T12:00:00Z"));
        CircuitBreaker cb = new CircuitBreaker(5, 0.6, 5, Duration.ofSeconds(30), 1, clock);

        // 3 failures + 2 successes = 60% failure rate over 5 calls (non-consecutive)
        cb.recordFailure("ep-2");
        cb.recordSuccess("ep-2");
        cb.recordFailure("ep-2");
        cb.recordSuccess("ep-2");
        assertEquals(State.CLOSED, cb.getState("ep-2"));

        cb.recordFailure("ep-2");
        assertEquals(0.6, cb.getFailureRate("ep-2"), 1e-6);
        assertEquals(State.OPEN, cb.getState("ep-2"));
    }

    @Test
    void limitsConcurrentHalfOpenProbesToOne() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-02T12:00:00Z"));
        CircuitBreaker cb = new CircuitBreaker(1, Duration.ofSeconds(10), 1, clock);

        cb.recordFailure("ep-3");
        assertEquals(State.OPEN, cb.getState("ep-3"));

        clock.advance(Duration.ofSeconds(10));
        assertTrue(cb.allowRequest("ep-3"));
        // Second concurrent probe is rejected while first probe is still in-flight
        assertFalse(cb.allowRequest("ep-3"));

        cb.recordSuccess("ep-3");
        assertEquals(State.CLOSED, cb.getState("ep-3"));
        assertTrue(cb.allowRequest("ep-3"));
    }

    @Test
    void releasesHalfOpenProbeWhenNotCompleted() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-02T12:00:00Z"));
        CircuitBreaker cb = new CircuitBreaker(1, Duration.ofSeconds(10), 1, clock);

        cb.recordFailure("ep-4");
        clock.advance(Duration.ofSeconds(10));
        assertTrue(cb.allowRequest("ep-4"));
        assertFalse(cb.allowRequest("ep-4"));

        // Release without completing -> next probe is allowed
        cb.releaseProbe("ep-4");
        assertTrue(cb.allowRequest("ep-4"));
    }

    @Test
    void lateFailureWhileAlreadyOpenDoesNotExtendOpenDuration() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-02T12:00:00Z"));
        CircuitBreaker cb = new CircuitBreaker(1, Duration.ofSeconds(10), 1, clock);

        cb.recordFailure("ep-5");
        assertEquals(State.OPEN, cb.getState("ep-5"));

        // Late failure from previously in-flight call at T+9s must not reset openedAt
        clock.advance(Duration.ofSeconds(9));
        cb.recordFailure("ep-5");

        // At T+10s, circuit must still transition to HALF_OPEN
        clock.advance(Duration.ofSeconds(1));
        assertTrue(cb.allowRequest("ep-5"));
        assertEquals(State.HALF_OPEN, cb.getState("ep-5"));
    }
}
