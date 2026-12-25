package com.webhook.engine.resilience;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;

/**
 * Full-jitter exponential backoff calculator:
 * {@code delay = random(0, min(maxDelay, baseDelay * multiplier^attempt))}.
 */
public class ExponentialBackoffJitter {

    private final Duration baseDelay;
    private final Duration maxDelay;
    private final double multiplier;
    private final Supplier<RandomGenerator> randomSupplier;

    public ExponentialBackoffJitter(Duration baseDelay, Duration maxDelay, double multiplier) {
        this(baseDelay, maxDelay, multiplier, (Supplier<RandomGenerator>) ThreadLocalRandom::current);
    }

    public ExponentialBackoffJitter(Duration baseDelay, Duration maxDelay, double multiplier, RandomGenerator random) {
        this(baseDelay, maxDelay, multiplier, () -> random);
        Objects.requireNonNull(random, "random must not be null");
    }

    private ExponentialBackoffJitter(
            Duration baseDelay, Duration maxDelay, double multiplier, Supplier<RandomGenerator> randomSupplier) {
        Objects.requireNonNull(baseDelay, "baseDelay must not be null");
        Objects.requireNonNull(maxDelay, "maxDelay must not be null");
        if (baseDelay.isNegative() || baseDelay.isZero()) {
            throw new IllegalArgumentException("baseDelay must be > 0");
        }
        if (maxDelay.compareTo(baseDelay) < 0) {
            throw new IllegalArgumentException("maxDelay must be >= baseDelay");
        }
        if (!Double.isFinite(multiplier) || multiplier < 1.0) {
            throw new IllegalArgumentException("multiplier must be >= 1.0");
        }
        this.baseDelay = baseDelay;
        this.maxDelay = maxDelay;
        this.multiplier = multiplier;
        this.randomSupplier = randomSupplier;
    }

    public Duration nextDelay(int attempt) {
        long boundedMillis = maxPossibleDelay(attempt).toMillis();
        if (boundedMillis <= 0) {
            return Duration.ZERO;
        }
        long bound = boundedMillis == Long.MAX_VALUE ? Long.MAX_VALUE : boundedMillis + 1;
        long jitteredMillis = randomSupplier.get().nextLong(bound);
        return Duration.ofMillis(jitteredMillis);
    }

    public Duration maxPossibleDelay(int attempt) {
        if (attempt < 0) {
            throw new IllegalArgumentException("attempt must be >= 0");
        }
        long capMillis = maxDelay.toMillis();
        double baseMillis = baseDelay.toNanos() / 1_000_000.0;
        double rawMillis = baseMillis * Math.pow(multiplier, attempt);
        return Duration.ofMillis((long) Math.min(capMillis, rawMillis));
    }
}
