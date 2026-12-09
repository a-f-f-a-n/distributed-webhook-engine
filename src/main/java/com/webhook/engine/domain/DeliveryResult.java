package com.webhook.engine.domain;

public record DeliveryResult(
        boolean delivered,
        int statusCode,
        String errorMessage,
        DeliveryStatus resultingStatus,
        boolean shouldAcknowledge,
        boolean leaseExpired
) {
    public DeliveryResult(boolean delivered, int statusCode, String errorMessage, DeliveryStatus resultingStatus) {
        this(delivered, statusCode, errorMessage, resultingStatus, true, false);
    }

    public DeliveryResult(
            boolean delivered,
            int statusCode,
            String errorMessage,
            DeliveryStatus resultingStatus,
            boolean shouldAcknowledge) {
        this(delivered, statusCode, errorMessage, resultingStatus, shouldAcknowledge, false);
    }

    public static DeliveryResult success(int statusCode) {
        return new DeliveryResult(true, statusCode, null, DeliveryStatus.DELIVERED, true, false);
    }

    public static DeliveryResult retryScheduled(int statusCode, String errorMessage) {
        return new DeliveryResult(false, statusCode, errorMessage, DeliveryStatus.RETRY_SCHEDULED, true, false);
    }

    public static DeliveryResult deadLettered(int statusCode, String errorMessage) {
        return new DeliveryResult(false, statusCode, errorMessage, DeliveryStatus.DEAD_LETTER, true, false);
    }

    public static DeliveryResult deferred(String reason) {
        return new DeliveryResult(false, 0, reason, DeliveryStatus.RETRY_SCHEDULED, false, false);
    }

    public static DeliveryResult expiredLease() {
        return new DeliveryResult(false, 0, "Delivery lease expired", DeliveryStatus.RETRY_SCHEDULED, false, true);
    }
}
