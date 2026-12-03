package com.webhook.engine.api.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

public record CreateEndpointRequest(
        @NotBlank String tenantId,
        @NotBlank String targetUrl,
        @NotBlank String signingSecret,
        @Min(1) int maxRequestsPerSecond,
        @Min(1) int burstCapacity
) {
}
