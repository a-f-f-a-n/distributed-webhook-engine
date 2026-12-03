package com.webhook.engine.domain;

public record DeliveryResult(
        boolean delivered,
        int statusCode,
        String errorMessage,
        DeliveryStatus resultingStatus
) {
    public static DeliveryResult success(int statusCode) {
        return new DeliveryResult(true, statusCode, null, DeliveryStatus.DELIVERED);
    }

    public static DeliveryResult retryScheduled(int statusCode, String errorMessage) {
        return new DeliveryResult(false, statusCode, errorMessage, DeliveryStatus.RETRY_SCHEDULED);
    }

    public static DeliveryResult deadLettered(int statusCode, String errorMessage) {
        return new DeliveryResult(false, statusCode, errorMessage, DeliveryStatus.DEAD_LETTER);
    }
}
