package com.webhook.engine.api.dto;

import com.webhook.engine.domain.DeliveryStatus;

public record DispatchWebhookResponse(
        String eventId,
        DeliveryStatus status
) {
}
