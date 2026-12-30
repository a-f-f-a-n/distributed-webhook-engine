package com.webhook.engine.adapter.redis;

import com.webhook.engine.adapter.memory.InMemoryWebhookQueueAdapter;
import com.webhook.engine.adapter.memory.InMemoryWebhookRepositoryAdapter;
import com.webhook.engine.domain.WebhookEndpoint;
import com.webhook.engine.port.WebhookHttpClientPort.HttpResponse;
import com.webhook.engine.service.WebhookDeliveryEngine;
import com.webhook.engine.support.MutableClock;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

@Testcontainers(disabledWithoutDocker = true)
class RedisEndpointCacheInvalidatorTest {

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
    void broadcastsEndpointCacheInvalidationAcrossSubscriberInstances() throws Exception {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-08T12:00:00Z"));
        InMemoryWebhookRepositoryAdapter repository = new InMemoryWebhookRepositoryAdapter();
        InMemoryWebhookQueueAdapter queue = new InMemoryWebhookQueueAdapter(clock);

        WebhookEndpoint enabledEp = new WebhookEndpoint(
                "ep-pubsub", "tenant-1", "https://example.com/hook", "secret", true, 10, 20, clock.instant());
        repository.saveEndpoint(enabledEp);

        WebhookDeliveryEngine engineB = WebhookDeliveryEngine.builder(
                repository, queue, (url, body, headers) -> new HttpResponse(200, "ok", null))
                .hmacSigner(new com.webhook.engine.security.HmacSigner())
                .rateLimiter(new com.webhook.engine.resilience.TokenBucketRateLimiter(clock))
                .circuitBreaker(new com.webhook.engine.resilience.CircuitBreaker(
                        2, java.time.Duration.ofSeconds(30), 1, clock))
                .backoff(new com.webhook.engine.resilience.ExponentialBackoffJitter(
                        java.time.Duration.ofMillis(100), java.time.Duration.ofSeconds(10), 2.0))
                .clock(clock)
                .build();

        RedisMessageListenerContainer container = new RedisMessageListenerContainer();
        try {
            assertTrue(engineB.findEndpointCached("ep-pubsub").orElseThrow().enabled());

            // Update endpoint in DB while engineB clock stays frozen -> cache remains stale
            WebhookEndpoint disabledEp = new WebhookEndpoint(
                    "ep-pubsub", "tenant-1", "https://example.com/hook", "secret", false, 10, 20, clock.instant());
            repository.saveEndpoint(disabledEp);
            assertTrue(engineB.findEndpointCached("ep-pubsub").orElseThrow().enabled());

            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<String> invalidated = new AtomicReference<>();
            container.setConnectionFactory(connectionFactory);
            container.addMessageListener(
                    RedisEndpointCacheInvalidator.listenerFor(id -> {
                        engineB.invalidateEndpointCache(id);
                        invalidated.set(id);
                        latch.countDown();
                    }),
                    ChannelTopic.of(RedisEndpointCacheInvalidator.INVALIDATION_CHANNEL));
            container.afterPropertiesSet();
            container.start();

            RedisEndpointCacheInvalidator invalidator = new RedisEndpointCacheInvalidator(redisTemplate);
            for (int attempt = 0; attempt < 40 && latch.getCount() > 0; attempt++) {
                invalidator.publishInvalidation("ep-pubsub");
                latch.await(50, TimeUnit.MILLISECONDS);
            }

            assertEquals(0, latch.getCount());
            assertEquals("ep-pubsub", invalidated.get());
            assertFalse(engineB.findEndpointCached("ep-pubsub").orElseThrow().enabled());
        } finally {
            container.destroy();
            engineB.close();
        }
    }

    @Test
    void swallowsRedisPublishFailureGracefully() {
        StringRedisTemplate failingTemplate = mock(StringRedisTemplate.class);
        doThrow(new RuntimeException("Redis down"))
                .when(failingTemplate)
                .convertAndSend(anyString(), anyString());

        RedisEndpointCacheInvalidator invalidator = new RedisEndpointCacheInvalidator(failingTemplate);
        assertDoesNotThrow(() -> invalidator.publishInvalidation("ep-1"));
    }
}
