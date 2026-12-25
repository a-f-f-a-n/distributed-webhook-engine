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
            if tokens == nil or ts == nil then
              tokens = capacity
              ts = now
            else
              local elapsed = math.max(0, now - ts) / 1000.0
              tokens = math.min(capacity, tokens + elapsed * refill)
              ts = math.max(ts, now)
            end
            if tokens >= 1.0 then
              tokens = tokens - 1.0
              redis.call('HSET', key, 'tokens', tostring(tokens), 'ts', tostring(ts))
              redis.call('EXPIRE', key, ttl)
              return 1
            else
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
        RateLimiter.validateArgs(key, capacity, refillPerSecond);
        double rawTtl = Math.ceil(capacity / refillPerSecond) * 2.0;
        long ttlSeconds = Math.max(60L, Math.min(31_536_000L, (long) Math.min(rawTtl, 31_536_000.0)));
        try {
            Long allowed = redisTemplate.execute(
                    TOKEN_BUCKET_SCRIPT,
                    List.of(KEY_PREFIX + key),
                    Integer.toString(capacity),
                    Double.toString(refillPerSecond),
                    Long.toString(clock.millis()),
                    Long.toString(ttlSeconds)
            );
            if (allowed == null) {
                log.warn("Redis rate limiter returned null for key {}; falling back to local bucket", key);
                return localFallback.tryAcquire(key, capacity, refillPerSecond);
            }
            return allowed == 1L;
        } catch (RuntimeException ex) {
            log.warn("Redis rate limiter error for key {}; falling back to local bucket: {}", key, ex.getMessage());
            return localFallback.tryAcquire(key, capacity, refillPerSecond);
        }
    }
}
