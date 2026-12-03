package com.webhook.engine.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.webhook.engine.adapter.dynamodb.DynamoDbWebhookRepositoryAdapter;
import com.webhook.engine.adapter.http.JavaHttpWebhookClientAdapter;
import com.webhook.engine.adapter.memory.InMemoryWebhookQueueAdapter;
import com.webhook.engine.adapter.memory.InMemoryWebhookRepositoryAdapter;
import com.webhook.engine.adapter.sqs.SqsWebhookQueueAdapter;
import com.webhook.engine.port.WebhookHttpClientPort;
import com.webhook.engine.port.WebhookQueuePort;
import com.webhook.engine.port.WebhookRepositoryPort;
import com.webhook.engine.resilience.CircuitBreaker;
import com.webhook.engine.resilience.ExponentialBackoffJitter;
import com.webhook.engine.resilience.TokenBucketRateLimiter;
import com.webhook.engine.security.HmacSigner;
import com.webhook.engine.service.WebhookDeliveryEngine;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.sqs.SqsClient;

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
    public TokenBucketRateLimiter tokenBucketRateLimiter(Clock clock) {
        return new TokenBucketRateLimiter(clock);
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
    public WebhookHttpClientPort webhookHttpClientPort(WebhookProperties props) {
        var e = props.getEngine();
        return new JavaHttpWebhookClientAdapter(
                Duration.ofMillis(e.getHttpConnectTimeoutMs()),
                Duration.ofMillis(e.getHttpRequestTimeoutMs())
        );
    }

    @Bean
    @ConditionalOnProperty(prefix = "webhook.aws", name = "enabled", havingValue = "true")
    public SqsClient sqsClient(WebhookProperties props) {
        return SqsClient.builder()
                .region(Region.of(props.getAws().getRegion()))
                .build();
    }

    @Bean
    @ConditionalOnProperty(prefix = "webhook.aws", name = "enabled", havingValue = "true")
    public DynamoDbClient dynamoDbClient(WebhookProperties props) {
        return DynamoDbClient.builder()
                .region(Region.of(props.getAws().getRegion()))
                .build();
    }

    @Bean
    @ConditionalOnProperty(prefix = "webhook.aws", name = "enabled", havingValue = "true")
    public WebhookQueuePort sqsWebhookQueueAdapter(SqsClient sqsClient, ObjectMapper objectMapper, WebhookProperties props) {
        var sqs = props.getAws().getSqs();
        return new SqsWebhookQueueAdapter(sqsClient, objectMapper, sqs.getQueueUrl(), sqs.getDlqUrl());
    }

    @Bean
    @ConditionalOnProperty(prefix = "webhook.aws", name = "enabled", havingValue = "true")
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
    public WebhookQueuePort inMemoryWebhookQueueAdapter() {
        return new InMemoryWebhookQueueAdapter();
    }

    @Bean
    @ConditionalOnMissingBean(WebhookRepositoryPort.class)
    public WebhookRepositoryPort inMemoryWebhookRepositoryAdapter() {
        return new InMemoryWebhookRepositoryAdapter();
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
            WebhookProperties props,
            Clock clock) {
        return new WebhookDeliveryEngine(
                repository,
                queue,
                httpClient,
                hmacSigner,
                rateLimiter,
                circuitBreaker,
                backoff,
                props.getEngine().getMaxAttempts(),
                clock
        );
    }
}
