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
        this(baseDelay, maxDelay, multiplier, () -> Objects.requireNonNull(random, "random must not be null"));
        Objects.requireNonNull(random, "random must not be null");
    }

    private ExponentialBackoffJitter(
            Duration baseDelay, Duration maxDelay, double multiplier, Supplier<RandomGenerator> randomSupplier) {
        Objects.requireNonNull(baseDelay, "baseDelay must not be null");
        Objects.requireNonNull(maxDelay, "maxDelay must not be null");
        Objects.requireNonNull(randomSupplier, "randomSupplier must not be null");
        if (baseDelay.isNegative() || baseDelay.isZero()) {
            throw new IllegalArgumentException("baseDelay must be > 0");
        }
        if (maxDelay.compareTo(baseDelay) < 0) {
            throw new IllegalArgumentException("maxDelay must be >= baseDelay");
        }
        if (multiplier < 1.0) {
            throw new IllegalArgumentException("multiplier must be >= 1.0");
        }
        this.baseDelay = baseDelay;
        this.maxDelay = maxDelay;
        this.multiplier = multiplier;
        this.randomSupplier = randomSupplier;
    }

    public Duration nextDelay(int attempt) {
        if (attempt < 0) {
            throw new IllegalArgumentException("attempt must be >= 0");
        }
        long capMillis = maxDelay.toMillis();
        double rawMillis = baseDelay.toMillis() * Math.pow(multiplier, Math.min(attempt, 30));
        long boundedMillis = (long) Math.min(capMillis, rawMillis);
        if (boundedMillis <= 0) {
            return Duration.ZERO;
        }
        long jitteredMillis = randomSupplier.get().nextLong(boundedMillis + 1);
        return Duration.ofMillis(jitteredMillis);
    }

    public Duration maxPossibleDelay(int attempt) {
        if (attempt < 0) {
            throw new IllegalArgumentException("attempt must be >= 0");
        }
        long capMillis = maxDelay.toMillis();
        double rawMillis = baseDelay.toMillis() * Math.pow(multiplier, Math.min(attempt, 30));
        return Duration.ofMillis((long) Math.min(capMillis, rawMillis));
    }
}
