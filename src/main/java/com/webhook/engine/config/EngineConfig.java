package com.webhook.engine.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.webhook.engine.adapter.http.JavaHttpWebhookClientAdapter;
import com.webhook.engine.adapter.postgres.PostgresWebhookRepositoryAdapter;
import com.webhook.engine.adapter.redis.RedisEndpointCacheInvalidator;
import com.webhook.engine.adapter.sqs.SqsWebhookQueueAdapter;
import com.webhook.engine.port.EndpointCacheInvalidatorPort;
import com.webhook.engine.port.IdempotencyStorePort;
import com.webhook.engine.port.OutboxPort;
import com.webhook.engine.port.WebhookHttpClientPort;
import com.webhook.engine.port.WebhookQueuePort;
import com.webhook.engine.port.WebhookRepositoryPort;
import com.webhook.engine.resilience.CircuitBreaker;
import com.webhook.engine.resilience.DeficitRoundRobinScheduler;
import com.webhook.engine.resilience.ExponentialBackoffJitter;
import com.webhook.engine.resilience.RateLimiter;
import com.webhook.engine.resilience.RedisTokenBucketRateLimiter;
import com.webhook.engine.resilience.TokenBucketRateLimiter;
import com.webhook.engine.security.ApiKeyAuthFilter;
import com.webhook.engine.security.HmacSigner;
import com.webhook.engine.security.SecretEncryptor;
import com.webhook.engine.security.UrlValidator;
import com.webhook.engine.service.EventReconciler;
import com.webhook.engine.service.OutboxPublisher;
import com.webhook.engine.service.WebhookDeliveryEngine;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.jdbc.core.JdbcTemplate;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;

import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;

@Configuration
@EnableConfigurationProperties(WebhookProperties.class)
public class EngineConfig {

    private static boolean isProd(Environment env) {
        return env.acceptsProfiles(Profiles.of("prod", "production"));
    }

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    public HmacSigner hmacSigner() {
        return new HmacSigner();
    }

    @Bean
    public UrlValidator urlValidator(WebhookProperties props, Environment env) {
        if (isProd(env) && props.getSecurity().isAllowPrivateTargets()) {
            throw new IllegalStateException("Production profile must not enable webhook.security.allow-private-targets");
        }
        return new UrlValidator(props.getSecurity().isAllowPrivateTargets());
    }

    @Bean
    public SecretEncryptor secretEncryptor(WebhookProperties props, Environment env) {
        String key = props.getSecurity().getEncryptionKey();
        if (isProd(env)) {
            if (key == null || key.isBlank() || key.trim().length() < 16
                    || WebhookProperties.DEFAULT_DEV_ENCRYPTION_KEY.equals(key)) {
                throw new IllegalStateException("Production profile requires a non-default webhook.security.encryption-key (>= 16 non-blank chars)");
            }
        }
        return new SecretEncryptor(key);
    }

    @Bean
    @ConditionalOnProperty(prefix = "webhook.redis", name = "enabled", havingValue = "true")
    public RateLimiter redisRateLimiter(
            StringRedisTemplate redisTemplate,
            WebhookProperties props,
            MeterRegistry meterRegistry,
            Clock clock) {
        var redis = props.getRedis();
        return new RedisTokenBucketRateLimiter(
                redisTemplate,
                clock,
                redis.getRateLimitLeaseBatchSize(),
                redis.getFallbackRateDivisor(),
                meterRegistry);
    }

    @Bean
    @ConditionalOnMissingBean(RateLimiter.class)
    public RateLimiter tokenBucketRateLimiter(Clock clock) {
        return new TokenBucketRateLimiter(clock);
    }

    @Bean
    public FilterRegistrationBean<ApiKeyAuthFilter> apiKeyAuthFilter(
            WebhookProperties props,
            RateLimiter rateLimiter,
            Environment env) {
        var sec = props.getSecurity();
        boolean prod = isProd(env);
        Map<String, String> apiKeys = sec.getApiKeys();
        if (prod) {
            if (apiKeys.isEmpty()) {
                throw new IllegalStateException("Production profile requires at least one configured API key in webhook.security.api-keys");
            }
            if (apiKeys.containsKey("dev-api-key") || apiKeys.containsKey("tenant-b-key")) {
                throw new IllegalStateException("Production profile must not retain default dev-api-key or tenant-b-key");
            }
            apiKeys.forEach((k, v) -> {
                if (k == null || k.isBlank() || v == null || v.isBlank()) {
                    throw new IllegalStateException("Production profile API keys and tenant IDs must not be blank");
                }
            });
        } else if (apiKeys.isEmpty()) {
            apiKeys = Map.of("dev-api-key", "tenant-default", "tenant-b-key", "tenant-b");
        }
        FilterRegistrationBean<ApiKeyAuthFilter> reg = new FilterRegistrationBean<>();
        reg.setFilter(new ApiKeyAuthFilter(
                apiKeys,
                rateLimiter,
                sec.getApiRequestsPerSecond(),
                sec.getApiBurstCapacity()
        ));
        reg.addUrlPatterns("/api/v1/*");
        reg.setOrder(1);
        return reg;
    }

    @Bean
    public CircuitBreaker circuitBreaker(WebhookProperties props, Clock clock) {
        var e = props.getEngine();
        return new CircuitBreaker(
                e.getCircuitBreakerFailureThreshold(),
                Duration.ofMillis(e.getCircuitBreakerOpenDurationMs()),
                e.getCircuitBreakerHalfOpenSuccessThreshold(),
                clock
        );
    }

    @Bean
    public ExponentialBackoffJitter exponentialBackoffJitter(WebhookProperties props) {
        var e = props.getEngine();
        return new ExponentialBackoffJitter(
                Duration.ofMillis(e.getBaseBackoffMs()),
                Duration.ofMillis(e.getMaxBackoffMs()),
                e.getBackoffMultiplier()
        );
    }

    @Bean
    @ConditionalOnMissingBean(WebhookHttpClientPort.class)
    public WebhookHttpClientPort webhookHttpClientPort(WebhookProperties props, UrlValidator urlValidator) {
        var e = props.getEngine();
        return new JavaHttpWebhookClientAdapter(
                Duration.ofMillis(e.getHttpConnectTimeoutMs()),
                Duration.ofMillis(e.getHttpRequestTimeoutMs()),
                urlValidator
        );
    }

    @Bean
    @ConditionalOnProperty(prefix = "webhook.aws", name = "enabled", havingValue = "true")
    public SqsClient sqsClient(WebhookProperties props) {
        var builder = SqsClient.builder().region(Region.of(props.getAws().getRegion()));
        String override = props.getAws().getEndpointOverride();
        if (override != null && !override.isBlank()) {
            URI endpointUri = URI.create(override);
            builder.endpointOverride(endpointUri);
            String host = endpointUri.getHost();
            if (host != null && (host.equals("localhost") || host.equals("127.0.0.1") || host.contains("localstack"))) {
                builder.credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test")));
            }
        }
        return builder.build();
    }

    @Bean
    @ConditionalOnProperty(prefix = "webhook.aws", name = "enabled", havingValue = "true")
    public WebhookQueuePort sqsWebhookQueueAdapter(SqsClient sqsClient, ObjectMapper objectMapper, WebhookProperties props) {
        var sqs = props.getAws().getSqs();
        return new SqsWebhookQueueAdapter(
                sqsClient, objectMapper, sqs.getQueueUrl(), sqs.getDlqUrl(), sqs.isFairQueueEnabled());
    }

    @Bean
    @ConditionalOnProperty(prefix = "webhook.postgres", name = "enabled", havingValue = "true")
    public PostgresWebhookRepositoryAdapter postgresWebhookRepositoryAdapter(
            JdbcTemplate jdbcTemplate,
            ObjectMapper objectMapper,
            Clock clock) {
        return new PostgresWebhookRepositoryAdapter(jdbcTemplate, objectMapper, clock);
    }

    @Bean
    public OutboxPublisher outboxPublisher(
            OutboxPort outbox,
            WebhookQueuePort queue,
            IdempotencyStorePort idempotencyStore,
            MeterRegistry meterRegistry,
            Clock clock) {
        return new OutboxPublisher(outbox, queue, idempotencyStore, meterRegistry, clock);
    }

    @Bean
    public WebhookDeliveryEngine webhookDeliveryEngine(
            WebhookRepositoryPort repository,
            WebhookQueuePort queue,
            WebhookHttpClientPort httpClient,
            HmacSigner hmacSigner,
            RateLimiter rateLimiter,
            CircuitBreaker circuitBreaker,
            ExponentialBackoffJitter backoff,
            IdempotencyStorePort idempotencyStore,
            OutboxPort outbox,
            SecretEncryptor secretEncryptor,
            MeterRegistry meterRegistry,
            WebhookProperties props,
            Clock clock) {
        var e = props.getEngine();
        long leaseSeconds = Math.max(30L, (e.getHttpConnectTimeoutMs() + e.getHttpRequestTimeoutMs()) / 1000L + 15L);
        var endpointController = new com.webhook.engine.resilience.AdaptiveEndpointController(
                e.getPerEndpointInitialConcurrency(),
                e.getPerEndpointMinConcurrency(),
                e.getPerEndpointMaxConcurrency(),
                e.isAdaptiveConcurrencyEnabled(),
                e.getVegasRttEwmaAlpha(),
                meterRegistry);
        return WebhookDeliveryEngine.builder(repository, queue, httpClient)
                .hmacSigner(hmacSigner)
                .rateLimiter(rateLimiter)
                .circuitBreaker(circuitBreaker)
                .backoff(backoff)
                .scheduler(new DeficitRoundRobinScheduler<>())
                .idempotencyStore(idempotencyStore)
                .outbox(outbox)
                .secretEncryptor(secretEncryptor)
                .meterRegistry(meterRegistry)
                .endpointController(endpointController)
                .maxAttempts(e.getMaxAttempts())
                .maxInFlightDeliveries(e.getMaxInFlightDeliveries())
                .deliveryLeaseDuration(Duration.ofSeconds(leaseSeconds))
                .maxEventAge(Duration.ofHours(e.getMaxEventAgeHours()))
                .clock(clock)
                .build();
    }

    @Bean
    @ConditionalOnProperty(prefix = "webhook.redis", name = "enabled", havingValue = "true")
    public EndpointCacheInvalidatorPort redisEndpointCacheInvalidator(StringRedisTemplate redisTemplate) {
        return new RedisEndpointCacheInvalidator(redisTemplate);
    }

    @Bean
    @ConditionalOnMissingBean(EndpointCacheInvalidatorPort.class)
    public EndpointCacheInvalidatorPort noopEndpointCacheInvalidator() {
        return endpointId -> {};
    }

    @Bean
    @ConditionalOnProperty(prefix = "webhook.redis", name = "enabled", havingValue = "true")
    public RedisMessageListenerContainer endpointCacheInvalidationListenerContainer(
            RedisConnectionFactory connectionFactory,
            WebhookDeliveryEngine deliveryEngine) {
        RedisMessageListenerContainer container = new RedisMessageListenerContainer();
        container.setConnectionFactory(connectionFactory);
        container.addMessageListener(
                RedisEndpointCacheInvalidator.listenerFor(deliveryEngine::invalidateEndpointCache),
                ChannelTopic.of(RedisEndpointCacheInvalidator.INVALIDATION_CHANNEL));
        return container;
    }

    @Bean
    public EventReconciler eventReconciler(
            WebhookRepositoryPort repository,
            OutboxPort outbox,
            MeterRegistry meterRegistry,
            WebhookProperties props,
            Clock clock) {
        var r = props.getReconciler();
        var e = props.getEngine();
        return new EventReconciler(
                repository,
                outbox,
                Duration.ofSeconds(r.getStaleAfterSeconds()),
                Duration.ofHours(e.getMaxEventAgeHours()),
                r.getBatchSize(),
                meterRegistry,
                clock
        );
    }
}
