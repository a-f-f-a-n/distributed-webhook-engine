# Distributed Webhook Engine

A fault-tolerant, distributed webhook delivery engine built with **Java 21** and **Spring Boot 3**, designed for reliable at-least-once delivery with backpressure, tenant isolation, and cryptographic authenticity.

## Key Features

- **HMAC-SHA256 Signing (`HmacSigner`)**: Signs outbound payloads using `t=<epochSeconds>,v1=<hex>` over `<timestamp>.<payload>` with constant-time verification and replay-window validation.
- **Exponential Backoff + Full Jitter (`ExponentialBackoffJitter`)**: Computes bounded retry delays (`min(maxDelay, baseDelay * multiplier^attempt)`) with full jitter to prevent thundering-herd retries.
- **Token Bucket Rate Limiter (`TokenBucketRateLimiter`)**: Thread-safe, per-endpoint token bucket rate limiter with configurable burst capacity and refill rate.
- **Circuit Breaker (`CircuitBreaker`)**: Per-endpoint `CLOSED -> OPEN -> HALF_OPEN` state machine to short-circuit failing downstream targets and probe recovery.
- **Hexagonal AWS Adapters**:
  - **SQS (`SqsWebhookQueueAdapter`)**: Enqueues webhook events and delayed retries (up to SQS's 900s `DelaySeconds` limit) and routes exhausted deliveries to a DLQ.
  - **DynamoDB (`DynamoDbWebhookRepositoryAdapter`)**: Persists endpoint configurations, webhook delivery state, and attempt metadata.
  - **In-Memory Adapters**: Local/test profile adapters for running without AWS dependencies.

## Architecture

```
POST /api/v1/webhooks/dispatch
        │
        ▼
┌───────────────────┐     enqueue      ┌─────────────────────┐
│ WebhookController │ ───────────────► │  WebhookQueuePort   │ (SQS / In-Memory)
└───────────────────┘                  └─────────────────────┘
                                                  │
                                                  ▼
┌───────────────────────────────────────────────────────────────────┐
│                      WebhookDeliveryEngine                        │
│  1. TokenBucketRateLimiter (per endpoint)                         │
│  2. CircuitBreaker (CLOSED / OPEN / HALF_OPEN)                    │
│  3. HmacSigner (X-Webhook-Signature, X-Webhook-Timestamp)         │
│  4. JavaHttpWebhookClientAdapter (Java 21 HttpClient)             │
│  5. ExponentialBackoffJitter -> Re-enqueue delayed or DLQ         │
└───────────────────────────────────────────────────────────────────┘
        │                                         │
        ▼                                         ▼
┌─────────────────────────┐             ┌─────────────────────┐
│ WebhookRepositoryPort   │             │  Target Webhook URL │
│ (DynamoDB / In-Memory)  │             └─────────────────────┘
└─────────────────────────┘
```

## Running Tests

```bash
mvn test
```

## Running Locally

By default, the `local` profile is active (using in-memory queue and repository adapters):

```bash
mvn spring-boot:run
```

To enable AWS SQS & DynamoDB adapters, configure `webhook.aws.enabled=true` and provide `webhook.aws.sqs.queue-url`, `webhook.aws.sqs.dlq-url`, and DynamoDB table names in `application.yml`.
