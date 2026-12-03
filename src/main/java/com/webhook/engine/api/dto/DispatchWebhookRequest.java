package com.webhook.engine.api.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

import java.util.Map;

public record DispatchWebhookRequest(
        @NotBlank @Size(max = 64) String endpointId,
        @NotBlank @Size(max = 128) String eventType,
        @NotBlank @Size(max = 262_144) String payload,
        @Size(max = 20) Map<String, String> headers
) {
}
