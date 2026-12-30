package com.webhook.engine.domain;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

public record WebhookEvent(
        String eventId,
        String endpointId,
        String eventType,
        String payload,
        Map<String, String> headers,
        int attemptCount,
        int replayGeneration,
        long version,
        DeliveryStatus status,
        Instant createdAt,
        Instant generationStartedAt,
        Instant nextAttemptAt,
        String lastError
) {
    public WebhookEvent(
            String eventId,
            String endpointId,
            String eventType,
            String payload,
            Map<String, String> headers,
            int attemptCount,
            DeliveryStatus status,
            Instant createdAt,
            Instant nextAttemptAt,
            String lastError) {
        this(eventId, endpointId, eventType, payload, headers,
                attemptCount, 0, 0L, status, createdAt, createdAt, nextAttemptAt, lastError);
    }

    public WebhookEvent(
            String eventId,
            String endpointId,
            String eventType,
            String payload,
            Map<String, String> headers,
            int attemptCount,
            int replayGeneration,
            long version,
            DeliveryStatus status,
            Instant createdAt,
            Instant nextAttemptAt,
            String lastError) {
        this(eventId, endpointId, eventType, payload, headers,
                attemptCount, replayGeneration, version, status, createdAt, createdAt, nextAttemptAt, lastError);
    }

    public WebhookEvent {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(endpointId, "endpointId must not be null");
        Objects.requireNonNull(eventType, "eventType must not be null");
        Objects.requireNonNull(payload, "payload must not be null");
        headers = headers == null ? Map.of() : Map.copyOf(headers);
        if (attemptCount < 0) {
            throw new IllegalArgumentException("attemptCount must be >= 0");
        }
        if (replayGeneration < 0) {
            throw new IllegalArgumentException("replayGeneration must be >= 0");
        }
        if (status == null) {
            status = DeliveryStatus.PENDING;
        }
        Objects.requireNonNull(createdAt, "createdAt must not be null");
        if (generationStartedAt == null) {
            generationStartedAt = createdAt;
        }
    }

    public WebhookEvent withRetry(int nextAttemptCount, Instant nextAttemptAt, String error) {
        return new WebhookEvent(
                eventId, endpointId, eventType, payload, headers,
                nextAttemptCount, replayGeneration, version + 1,
                DeliveryStatus.RETRY_SCHEDULED, createdAt, generationStartedAt, nextAttemptAt, error
        );
    }

    public WebhookEvent withDelivered() {
        return new WebhookEvent(
                eventId, endpointId, eventType, payload, headers,
                attemptCount + 1, replayGeneration, version + 1,
                DeliveryStatus.DELIVERED, createdAt, generationStartedAt, null, null
        );
    }

    public WebhookEvent withDeadLetter(int finalAttemptCount, String error) {
        return new WebhookEvent(
                eventId, endpointId, eventType, payload, headers,
                finalAttemptCount, replayGeneration, version + 1,
                DeliveryStatus.DEAD_LETTER, createdAt, generationStartedAt, null, error
        );
    }

    public WebhookEvent withReplay(Instant replayedAt) {
        Objects.requireNonNull(replayedAt, "replayedAt must not be null");
        return new WebhookEvent(
                eventId, endpointId, eventType, payload, headers,
                0, replayGeneration + 1, version + 1,
                DeliveryStatus.PENDING, createdAt, replayedAt, null, null
        );
    }

    public WebhookEvent withLeaseClaim() {
        return new WebhookEvent(
                eventId, endpointId, eventType, payload, headers,
                attemptCount, replayGeneration, version + 1,
                status, createdAt, generationStartedAt, nextAttemptAt, lastError
        );
    }

    public WebhookEvent withReconcile(Instant reconciledAt) {
        Objects.requireNonNull(reconciledAt, "reconciledAt must not be null");
        return new WebhookEvent(
                eventId, endpointId, eventType, payload, headers,
                attemptCount, replayGeneration, version + 1,
                status, createdAt, generationStartedAt, reconciledAt, lastError
        );
    }

    @Override
    public String toString() {
        return "WebhookEvent[eventId=" + eventId
                + ", endpointId=" + endpointId
                + ", eventType=" + eventType
                + ", payload=[REDACTED:" + payload.length() + " chars]"
                + ", headers=[REDACTED:" + headers.size() + " entries]"
                + ", attemptCount=" + attemptCount
                + ", replayGeneration=" + replayGeneration
                + ", version=" + version
                + ", status=" + status
                + ", createdAt=" + createdAt + "]";
    }
}
