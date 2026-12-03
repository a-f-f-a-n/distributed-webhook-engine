package com.webhook.engine.api.dto;

import jakarta.validation.constraints.NotBlank;

import java.util.Map;

public record DispatchWebhookRequest(
        @NotBlank String endpointId,
        @NotBlank String eventType,
        @NotBlank String payload,
        Map<String, String> headers
) {
}
