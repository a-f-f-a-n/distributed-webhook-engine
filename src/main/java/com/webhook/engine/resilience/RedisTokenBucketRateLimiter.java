package com.webhook.engine.resilience;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.time.Clock;
import java.util.List;
import java.util.Objects;

/**
 * Distributed Redis token bucket rate limiter backed by an atomic Lua script.
 * Falls back to a local {@link TokenBucketRateLimiter} if Redis is transiently unreachable.
 */
public class RedisTokenBucketRateLimiter implements RateLimiter {

    private static final Logger log = LoggerFactory.getLogger(RedisTokenBucketRateLimiter.class);
    private static final String KEY_PREFIX = "webhook:ratelimit:";

    private static final DefaultRedisScript<Long> TOKEN_BUCKET_SCRIPT = new DefaultRedisScript<>("""
            local key = KEYS[1]
            local capacity = tonumber(ARGV[1])
            local refill = tonumber(ARGV[2])
            local now = tonumber(ARGV[3])
            local ttl = tonumber(ARGV[4])
            local data = redis.call('HMGET', key, 'tokens', 'ts')
            local tokens = tonumber(data[1])
            local ts = tonumber(data[2])
            if tokens == nil then
              tokens = capacity
              ts = now
            else
              local elapsed = math.max(0, now - ts) / 1000.0
              tokens = math.min(capacity, tokens + elapsed * refill)
              ts = now
            end
            if tokens >= 1.0 then
              tokens = tokens - 1.0
              redis.call('HMSET', key, 'tokens', tostring(tokens), 'ts', tostring(ts))
              redis.call('EXPIRE', key, ttl)
              return 1
            else
              redis.call('HMSET', key, 'tokens', tostring(tokens), 'ts', tostring(ts))
              redis.call('EXPIRE', key, ttl)
              return 0
            end
            """, Long.class);

    private final StringRedisTemplate redisTemplate;
    private final Clock clock;
    private final TokenBucketRateLimiter localFallback;

    public RedisTokenBucketRateLimiter(StringRedisTemplate redisTemplate, Clock clock) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate, "redisTemplate must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.localFallback = new TokenBucketRateLimiter(clock);
    }

    @Override
    public boolean tryAcquire(String key, int capacity, double refillPerSecond) {
        Objects.requireNonNull(key, "key must not be null");
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be > 0");
        }
        if (refillPerSecond <= 0.0) {
            throw new IllegalArgumentException("refillPerSecond must be > 0");
        }
        long ttlSeconds = Math.max(60L, (long) Math.ceil(capacity / refillPerSecond) * 2L);
        try {
            Long allowed = redisTemplate.execute(
                    TOKEN_BUCKET_SCRIPT,
                    List.of(KEY_PREFIX + key),
                    Integer.toString(capacity),
                    Double.toString(refillPerSecond),
                    Long.toString(clock.millis()),
                    Long.toString(ttlSeconds)
            );
            return allowed != null && allowed == 1L;
        } catch (RuntimeException ex) {
            log.warn("Redis rate limiter error for key {}; falling back to local bucket: {}", key, ex.getMessage());
            return localFallback.tryAcquire(key, capacity, refillPerSecond);
        }
    }
}
