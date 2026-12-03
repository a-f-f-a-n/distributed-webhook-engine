package com.webhook.engine.resilience;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ExponentialBackoffJitterTest {

    @Test
    void computesBoundedExponentialCapAndFullJitter() {
        ExponentialBackoffJitter backoff = new ExponentialBackoffJitter(
                Duration.ofMillis(100),
                Duration.ofMillis(1_000),
                2.0,
                new Random(42L)
        );

        assertEquals(Duration.ofMillis(100), backoff.maxPossibleDelay(0));
        assertEquals(Duration.ofMillis(200), backoff.maxPossibleDelay(1));
        assertEquals(Duration.ofMillis(400), backoff.maxPossibleDelay(2));
        assertEquals(Duration.ofMillis(800), backoff.maxPossibleDelay(3));
        assertEquals(Duration.ofMillis(1_000), backoff.maxPossibleDelay(4));
        assertEquals(Duration.ofMillis(1_000), backoff.maxPossibleDelay(10));

        for (int attempt = 0; attempt < 10; attempt++) {
            Duration max = backoff.maxPossibleDelay(attempt);
            for (int i = 0; i < 20; i++) {
                Duration actual = backoff.nextDelay(attempt);
                assertTrue(actual.toMillis() >= 0 && actual.toMillis() <= max.toMillis());
            }
        }
    }
}
