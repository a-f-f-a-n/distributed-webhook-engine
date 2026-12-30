package com.webhook.engine.resilience;

import com.webhook.engine.support.MutableClock;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers(disabledWithoutDocker = true)
class RedisTokenBucketRateLimiterTest {

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7-alpine")
            .withExposedPorts(6379);

    private static LettuceConnectionFactory connectionFactory;
    private static StringRedisTemplate redisTemplate;

    @BeforeAll
    static void initRedis() {
        connectionFactory = new LettuceConnectionFactory(REDIS.getHost(), REDIS.getMappedPort(6379));
        connectionFactory.afterPropertiesSet();
        redisTemplate = new StringRedisTemplate(connectionFactory);
        redisTemplate.afterPropertiesSet();
    }

    @AfterAll
    static void closeRedis() {
        if (connectionFactory != null) {
            connectionFactory.destroy();
        }
    }

    @Test
    void enforcesGlobalTokenBucketAcrossSeparateLimiterInstances() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-07T12:00:00Z"));
        RedisTokenBucketRateLimiter workerA = new RedisTokenBucketRateLimiter(redisTemplate, clock);
        RedisTokenBucketRateLimiter workerB = new RedisTokenBucketRateLimiter(redisTemplate, clock);

        String key = "ep-shared-1";
        // Capacity = 3, refill = 2/sec -> shared across workerA and workerB
        assertTrue(workerA.tryAcquire(key, 3, 2.0));
        assertTrue(workerB.tryAcquire(key, 3, 2.0));
        assertTrue(workerA.tryAcquire(key, 3, 2.0));
        assertFalse(workerB.tryAcquire(key, 3, 2.0));

        // Advance clock by 500ms -> 1 token refilled
        clock.advance(Duration.ofMillis(500));
        assertTrue(workerB.tryAcquire(key, 3, 2.0));
        assertFalse(workerA.tryAcquire(key, 3, 2.0));
    }

    @Test
    void leasesBatchedTokensAndRespectsGlobalCapacity() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-07T13:00:00Z"));
        RedisTokenBucketRateLimiter leasedWorker = new RedisTokenBucketRateLimiter(redisTemplate, clock, 5);
        RedisTokenBucketRateLimiter observer = new RedisTokenBucketRateLimiter(redisTemplate, clock, 1);

        String key = "ep-leased-1";
        // Capacity = 20, effectiveBatch = min(5, 20/4) = 5 -> first call leases 5 tokens
        assertTrue(leasedWorker.tryAcquire(key, 20, 10.0));
        // Consume the other 4 leased tokens locally, then trigger a second lease of 5 (10 total)
        for (int i = 0; i < 9; i++) {
            assertTrue(leasedWorker.tryAcquire(key, 20, 10.0));
        }
        // Only 10 tokens remain globally for observer at same timestamp
        int observerAllowed = 0;
        for (int i = 0; i < 15; i++) {
            if (observer.tryAcquire(key, 20, 10.0)) {
                observerAllowed++;
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(10, observerAllowed);
        // After lease expires with global capacity exhausted, leasedWorker is denied
        clock.advance(Duration.ofMillis(10));
        assertFalse(observer.tryAcquire(key, 20, 10.0));
    }

    @Test
    @SuppressWarnings("unchecked")
    void scalesDownLimitAndIncrementsFallbackCounterDuringRedisOutage() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-07T14:00:00Z"));
        StringRedisTemplate failingTemplate = org.mockito.Mockito.mock(StringRedisTemplate.class);
        org.mockito.Mockito.when(failingTemplate.execute(
                org.mockito.ArgumentMatchers.any(org.springframework.data.redis.core.script.RedisScript.class),
                org.mockito.ArgumentMatchers.anyList(),
                org.mockito.ArgumentMatchers.any(Object[].class)))
                .thenThrow(new RuntimeException("Redis unreachable"));

        io.micrometer.core.instrument.simple.SimpleMeterRegistry registry =
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        RedisTokenBucketRateLimiter limiter =
                new RedisTokenBucketRateLimiter(failingTemplate, clock, 1, 2, registry);

        // capacity=4, refill=2.0/s with divisor=2 -> scaled capacity=2, scaled refill=1.0/s
        assertTrue(limiter.tryAcquire("ep-outage", 4, 2.0));
        assertTrue(limiter.tryAcquire("ep-outage", 4, 2.0));
        assertFalse(limiter.tryAcquire("ep-outage", 4, 2.0));
        org.junit.jupiter.api.Assertions.assertEquals(
                3.0, registry.counter("webhook.ratelimit.redis.fallback").count());

        clock.advance(Duration.ofSeconds(1));
        assertTrue(limiter.tryAcquire("ep-outage", 4, 2.0));
        assertFalse(limiter.tryAcquire("ep-outage", 4, 2.0));
    }
}
