package com.webhook.engine.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.webhook.engine.adapter.dynamodb.DynamoDbIdempotencyStoreAdapter;
import com.webhook.engine.adapter.dynamodb.DynamoDbWebhookRepositoryAdapter;
import com.webhook.engine.adapter.http.JavaHttpWebhookClientAdapter;
import com.webhook.engine.adapter.memory.InMemoryIdempotencyStoreAdapter;
import com.webhook.engine.adapter.memory.InMemoryOutboxAdapter;
import com.webhook.engine.adapter.memory.InMemoryWebhookQueueAdapter;
import com.webhook.engine.adapter.memory.InMemoryWebhookRepositoryAdapter;
import com.webhook.engine.adapter.postgres.PostgresWebhookRepositoryAdapter;
import com.webhook.engine.adapter.sqs.SqsWebhookQueueAdapter;
import com.webhook.engine.port.IdempotencyStorePort;
import com.webhook.engine.port.OutboxPort;
import com.webhook.engine.port.WebhookHttpClientPort;
import com.webhook.engine.port.WebhookQueuePort;
import com.webhook.engine.port.WebhookRepositoryPort;
import com.webhook.engine.resilience.CircuitBreaker;
import com.webhook.engine.resilience.DeficitRoundRobinScheduler;
import com.webhook.engine.resilience.ExponentialBackoffJitter;
import com.webhook.engine.resilience.TokenBucketRateLimiter;
import com.webhook.engine.security.ApiKeyAuthFilter;
import com.webhook.engine.security.HmacSigner;
import com.webhook.engine.security.SecretEncryptor;
import com.webhook.engine.security.UrlValidator;
import com.webhook.engine.service.OutboxPublisher;
import com.webhook.engine.service.WebhookDeliveryEngine;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.sqs.SqsClient;

import java.net.URI;
import java.time.Clock;
import java.time.Duration;

@Configuration
@EnableConfigurationProperties(WebhookProperties.class)
public class EngineConfig {

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    public HmacSigner hmacSigner() {
        return new HmacSigner();
    }

    @Bean
    public UrlValidator urlValidator(WebhookProperties props) {
        return new UrlValidator(props.getSecurity().isAllowPrivateTargets());
    }

    @Bean
    public SecretEncryptor secretEncryptor(WebhookProperties props, org.springframework.core.env.Environment env) {
        String key = props.getSecurity().getEncryptionKey();
        boolean isProd = java.util.Arrays.asList(env.getActiveProfiles()).contains("prod");
        if (isProd) {
            if ("dev-only-change-me-in-production".equals(key) || key == null || key.length() < 16) {
                throw new IllegalStateException("Production profile requires a non-default webhook.security.encryption-key (>= 16 chars)");
            }
            if (props.getSecurity().getApiKeys().isEmpty()) {
                throw new IllegalStateException("Production profile requires at least one configured API key in webhook.security.api-keys");
            }
            if (props.getSecurity().getApiKeys().containsKey("dev-api-key")
                    || props.getSecurity().getApiKeys().containsKey("tenant-b-key")) {
                throw new IllegalStateException("Production profile must not retain default dev-api-key or tenant-b-key");
            }
            if (props.getSecurity().isAllowPrivateTargets()) {
                throw new IllegalStateException("Production profile must not enable webhook.security.allow-private-targets");
            }
        }
        return new SecretEncryptor(key);
    }

    @Bean
    public TokenBucketRateLimiter tokenBucketRateLimiter(Clock clock) {
        return new TokenBucketRateLimiter(clock);
    }

    @Bean
    public FilterRegistrationBean<ApiKeyAuthFilter> apiKeyAuthFilter(
            WebhookProperties props,
            TokenBucketRateLimiter rateLimiter,
            org.springframework.core.env.Environment env) {
        var sec = props.getSecurity();
        boolean isProd = java.util.Arrays.asList(env.getActiveProfiles()).contains("prod");
        java.util.Map<String, String> apiKeys = sec.getApiKeys();
        if (!isProd && apiKeys.isEmpty()) {
            apiKeys = java.util.Map.of("dev-api-key", "tenant-default", "tenant-b-key", "tenant-b");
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
            builder.endpointOverride(URI.create(override))
                    .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test")));
        }
        return builder.build();
    }

    @Bean
    @ConditionalOnProperty(prefix = "webhook.aws", name = "enabled", havingValue = "true")
    public DynamoDbClient dynamoDbClient(WebhookProperties props) {
        var builder = DynamoDbClient.builder().region(Region.of(props.getAws().getRegion()));
        String override = props.getAws().getEndpointOverride();
        if (override != null && !override.isBlank()) {
            builder.endpointOverride(URI.create(override))
                    .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test")));
        }
        return builder.build();
    }

    @Bean
    @ConditionalOnProperty(prefix = "webhook.aws", name = "enabled", havingValue = "true")
    public WebhookQueuePort sqsWebhookQueueAdapter(SqsClient sqsClient, ObjectMapper objectMapper, WebhookProperties props) {
        var sqs = props.getAws().getSqs();
        return new SqsWebhookQueueAdapter(sqsClient, objectMapper, sqs.getQueueUrl(), sqs.getDlqUrl());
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
    @ConditionalOnProperty(prefix = "webhook.aws", name = "enabled", havingValue = "true")
    @ConditionalOnMissingBean(IdempotencyStorePort.class)
    public IdempotencyStorePort dynamoDbIdempotencyStoreAdapter(
            DynamoDbClient dynamoDbClient,
            WebhookProperties props,
            Clock clock) {
        return new DynamoDbIdempotencyStoreAdapter(
                dynamoDbClient,
                props.getAws().getDynamodb().getIdempotencyTable(),
                clock
        );
    }

    @Bean
    @ConditionalOnProperty(prefix = "webhook.aws", name = "enabled", havingValue = "true")
    @ConditionalOnMissingBean(WebhookRepositoryPort.class)
    public WebhookRepositoryPort dynamoDbWebhookRepositoryAdapter(
            DynamoDbClient dynamoDbClient,
            ObjectMapper objectMapper,
            WebhookProperties props) {
        var ddb = props.getAws().getDynamodb();
        return new DynamoDbWebhookRepositoryAdapter(
                dynamoDbClient,
                objectMapper,
                ddb.getEndpointsTable(),
                ddb.getEventsTable(),
                ddb.getAttemptsTable()
        );
    }

    @Bean
    @ConditionalOnMissingBean(WebhookQueuePort.class)
    public WebhookQueuePort inMemoryWebhookQueueAdapter(Clock clock) {
        return new InMemoryWebhookQueueAdapter(clock);
    }

    @Bean
    @ConditionalOnMissingBean(WebhookRepositoryPort.class)
    public WebhookRepositoryPort inMemoryWebhookRepositoryAdapter() {
        return new InMemoryWebhookRepositoryAdapter();
    }

    @Bean
    @ConditionalOnMissingBean(IdempotencyStorePort.class)
    public IdempotencyStorePort inMemoryIdempotencyStoreAdapter(Clock clock) {
        return new InMemoryIdempotencyStoreAdapter(clock);
    }

    @Bean
    @ConditionalOnMissingBean(OutboxPort.class)
    public OutboxPort inMemoryOutboxAdapter(Clock clock, WebhookRepositoryPort repository) {
        return new InMemoryOutboxAdapter(clock, repository);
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
            TokenBucketRateLimiter rateLimiter,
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
        return new WebhookDeliveryEngine(
                repository,
                queue,
                httpClient,
                hmacSigner,
                rateLimiter,
                circuitBreaker,
                backoff,
                new DeficitRoundRobinScheduler<WebhookQueuePort.QueueMessage>(),
                idempotencyStore,
                outbox,
                secretEncryptor,
                meterRegistry,
                e.getMaxAttempts(),
                32,
                Duration.ofSeconds(leaseSeconds),
                Duration.ofHours(e.getMaxEventAgeHours()),
                clock
        );
    }
}
