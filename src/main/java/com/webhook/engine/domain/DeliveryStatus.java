package com.webhook.engine.domain;

public enum DeliveryStatus {
    PENDING,
    DELIVERED,
    RETRY_SCHEDULED,
    DEAD_LETTER
}
