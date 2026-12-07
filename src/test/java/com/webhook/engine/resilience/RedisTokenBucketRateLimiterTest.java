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
}
