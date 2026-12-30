package com.webhook.engine.resilience;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.time.Clock;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Distributed Redis rate limiter implementing single-key GCRA via an atomic Lua script,
 * with optional local batch token leasing to reduce Redis round-trips under high throughput.
 * Falls back to a local {@link TokenBucketRateLimiter} if Redis is transiently unreachable.
 */
public class RedisTokenBucketRateLimiter implements RateLimiter {

    private static final Logger log = LoggerFactory.getLogger(RedisTokenBucketRateLimiter.class);
    private static final String KEY_PREFIX = "webhook:ratelimit:";
    private static final int MAX_LOCAL_LEASES = 10_000;

    private static final DefaultRedisScript<Long> GCRA_SCRIPT = new DefaultRedisScript<>("""
            local key = KEYS[1]
            local emission = tonumber(ARGV[1])
            local burst = tonumber(ARGV[2])
            local now = tonumber(ARGV[3])
            local ttl = tonumber(ARGV[4])
            local cost = tonumber(ARGV[5])
            local tat = tonumber(redis.call('GET', key))
            if tat == nil then
              tat = now
            end
            local base = math.max(now, tat)
            local new_tat = base + (emission * cost)
            if (new_tat - now) <= burst then
              redis.call('SET', key, string.format('%.0f', new_tat), 'EX', ttl)
              return cost
            end
            if cost > 1 then
              local available = math.floor((burst - (base - now)) / emission)
              if available >= 1 then
                local granted = math.min(cost, available)
                local partial_tat = base + (emission * granted)
                redis.call('SET', key, string.format('%.0f', partial_tat), 'EX', ttl)
                return granted
              end
            end
            return 0
            """, Long.class);

    private static final class LocalLease {
        final AtomicInteger remaining = new AtomicInteger(0);
        volatile long expiresAtMillis;
    }

    private final StringRedisTemplate redisTemplate;
    private final Clock clock;
    private final int leaseBatchSize;
    private final int fallbackRateDivisor;
    private final Counter fallbackCounter;
    private final TokenBucketRateLimiter localFallback;
    private final ConcurrentMap<String, LocalLease> localLeases = new ConcurrentHashMap<>();

    public RedisTokenBucketRateLimiter(StringRedisTemplate redisTemplate, Clock clock) {
        this(redisTemplate, clock, 1, 1, new SimpleMeterRegistry());
    }

    public RedisTokenBucketRateLimiter(StringRedisTemplate redisTemplate, Clock clock, int leaseBatchSize) {
        this(redisTemplate, clock, leaseBatchSize, 1, new SimpleMeterRegistry());
    }

    public RedisTokenBucketRateLimiter(
            StringRedisTemplate redisTemplate,
            Clock clock,
            int leaseBatchSize,
            int fallbackRateDivisor,
            MeterRegistry meterRegistry) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate, "redisTemplate must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        Objects.requireNonNull(meterRegistry, "meterRegistry must not be null");
        if (leaseBatchSize < 1) {
            throw new IllegalArgumentException("leaseBatchSize must be >= 1");
        }
        if (fallbackRateDivisor < 1) {
            throw new IllegalArgumentException("fallbackRateDivisor must be >= 1");
        }
        this.leaseBatchSize = leaseBatchSize;
        this.fallbackRateDivisor = fallbackRateDivisor;
        this.fallbackCounter = Counter.builder("webhook.ratelimit.redis.fallback").register(meterRegistry);
        this.localFallback = new TokenBucketRateLimiter(clock);
    }

    @Override
    public boolean tryAcquire(String key, int capacity, double refillPerSecond) {
        RateLimiter.validateArgs(key, capacity, refillPerSecond);
        if (leaseBatchSize == 1) {
            return acquireFromRedis(key, capacity, refillPerSecond, 1) >= 1;
        }
        int effectiveBatch = Math.min(leaseBatchSize, Math.max(1, capacity / 4));
        if (effectiveBatch <= 1) {
            return acquireFromRedis(key, capacity, refillPerSecond, 1) >= 1;
        }
        long nowMillis = clock.millis();
        LocalLease lease = localLeases.get(key);
        if (lease == null) {
            if (localLeases.size() >= MAX_LOCAL_LEASES) {
                localLeases.entrySet().removeIf(e -> nowMillis > e.getValue().expiresAtMillis);
            }
            lease = localLeases.computeIfAbsent(key, k -> new LocalLease());
        }
        if (tryConsumeLease(lease, nowMillis)) {
            return true;
        }
        synchronized (lease) {
            long refreshedNow = clock.millis();
            if (tryConsumeLease(lease, refreshedNow)) {
                return true;
            }
            int granted = acquireFromRedis(key, capacity, refillPerSecond, effectiveBatch);
            if (granted <= 0) {
                return false;
            }
            long leaseWindowMs = Math.min(1_000L, Math.max(50L, Math.round(effectiveBatch * 1_000.0 / refillPerSecond)));
            lease.expiresAtMillis = refreshedNow + leaseWindowMs;
            lease.remaining.set(granted - 1);
            return true;
        }
    }

    private static boolean tryConsumeLease(LocalLease lease, long nowMillis) {
        if (nowMillis > lease.expiresAtMillis) {
            return false;
        }
        while (true) {
            int current = lease.remaining.get();
            if (current <= 0) {
                return false;
            }
            if (lease.remaining.compareAndSet(current, current - 1)) {
                return true;
            }
        }
    }

    private int acquireFromRedis(String key, int capacity, double refillPerSecond, int requestedCost) {
        double emissionD = 1_000_000.0 / refillPerSecond;
        long emissionMicros = Math.max(1L, Math.round(emissionD));
        long burstMicros = (long) Math.min(Long.MAX_VALUE / 4.0, Math.round(capacity * emissionD));
        long nowMicros = clock.millis() * 1_000L;
        double rawTtl = Math.ceil(capacity / refillPerSecond) * 2.0;
        long ttlSeconds = Math.max(60L, Math.min(31_536_000L, (long) Math.min(rawTtl, 31_536_000.0)));
        try {
            Long granted = redisTemplate.execute(
                    GCRA_SCRIPT,
                    List.of(KEY_PREFIX + key),
                    Long.toString(emissionMicros),
                    Long.toString(burstMicros),
                    Long.toString(nowMicros),
                    Long.toString(ttlSeconds),
                    Integer.toString(requestedCost)
            );
            if (granted == null) {
                log.warn("Redis rate limiter returned null for key {}; falling back to local bucket", key);
                return fallbackLocal(key, capacity, refillPerSecond);
            }
            return granted.intValue();
        } catch (RuntimeException ex) {
            log.warn("Redis rate limiter error for key {}; falling back to local bucket: {}", key, ex.getMessage());
            return fallbackLocal(key, capacity, refillPerSecond);
        }
    }

    private int fallbackLocal(String key, int capacity, double refillPerSecond) {
        fallbackCounter.increment();
        int scaledCapacity = Math.max(1, (int) Math.ceil(capacity / (double) fallbackRateDivisor));
        double scaledRate = Math.max(0.1, refillPerSecond / fallbackRateDivisor);
        return localFallback.tryAcquire(key, scaledCapacity, scaledRate) ? 1 : 0;
    }
}
