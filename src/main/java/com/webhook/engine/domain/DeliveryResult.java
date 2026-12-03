package com.webhook.engine.domain;

public record DeliveryResult(
        boolean delivered,
        int statusCode,
        String errorMessage,
        DeliveryStatus resultingStatus,
        boolean shouldAcknowledge
) {
    public DeliveryResult(boolean delivered, int statusCode, String errorMessage, DeliveryStatus resultingStatus) {
        this(delivered, statusCode, errorMessage, resultingStatus, true);
    }

    public static DeliveryResult success(int statusCode) {
        return new DeliveryResult(true, statusCode, null, DeliveryStatus.DELIVERED, true);
    }

    public static DeliveryResult retryScheduled(int statusCode, String errorMessage) {
        return new DeliveryResult(false, statusCode, errorMessage, DeliveryStatus.RETRY_SCHEDULED, true);
    }

    public static DeliveryResult deadLettered(int statusCode, String errorMessage) {
        return new DeliveryResult(false, statusCode, errorMessage, DeliveryStatus.DEAD_LETTER, true);
    }

    public static DeliveryResult deferred(String reason) {
        return new DeliveryResult(false, 0, reason, DeliveryStatus.RETRY_SCHEDULED, false);
    }
}
