package com.webhook.engine.adapter.redis;

import com.webhook.engine.port.EndpointCacheInvalidatorPort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * Broadcasts endpoint cache invalidations across instances using Redis Pub/Sub.
 * Publish failures are logged and swallowed so endpoint updates never fail if Redis is unavailable;
 * peers still refresh via the local endpoint cache TTL.
 */
public class RedisEndpointCacheInvalidator implements EndpointCacheInvalidatorPort {

    public static final String INVALIDATION_CHANNEL = "webhook:endpoint:invalidate";

    private static final Logger log = LoggerFactory.getLogger(RedisEndpointCacheInvalidator.class);

    private final StringRedisTemplate redisTemplate;

    public RedisEndpointCacheInvalidator(StringRedisTemplate redisTemplate) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate, "redisTemplate must not be null");
    }

    @Override
    public void publishInvalidation(String endpointId) {
        if (endpointId == null || endpointId.isBlank()) {
            return;
        }
        try {
            redisTemplate.convertAndSend(INVALIDATION_CHANNEL, endpointId);
        } catch (RuntimeException ex) {
            log.warn("Failed to broadcast endpoint cache invalidation for {}; peers will refresh via TTL: {}",
                    endpointId, ex.getMessage());
        }
    }

    public static MessageListener listenerFor(Consumer<String> localInvalidator) {
        Objects.requireNonNull(localInvalidator, "localInvalidator must not be null");
        return (message, pattern) -> {
            String endpointId = new String(message.getBody(), StandardCharsets.UTF_8).trim();
            if (!endpointId.isEmpty()) {
                localInvalidator.accept(endpointId);
            }
        };
    }
}
