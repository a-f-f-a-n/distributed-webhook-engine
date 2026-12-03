package com.webhook.engine.domain;

import java.time.Duration;
import java.time.Instant;

public record DeliveryAttempt(
        String eventId,
        int replayGeneration,
        int attemptNumber,
        int httpStatusCode,
        boolean success,
        String errorMessage,
        Duration latency,
        Instant attemptedAt
) {
    public DeliveryAttempt(
            String eventId,
            int attemptNumber,
            int httpStatusCode,
            boolean success,
            String errorMessage,
            Duration latency,
            Instant attemptedAt) {
        this(eventId, 0, attemptNumber, httpStatusCode, success, errorMessage, latency, attemptedAt);
    }
}
