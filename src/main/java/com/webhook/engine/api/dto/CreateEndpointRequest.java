package com.webhook.engine.api.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record CreateEndpointRequest(
        @NotBlank @Size(max = 2048) String targetUrl,
        @NotBlank @Size(min = 8, max = 512) String signingSecret,
        @Min(1) @Max(10_000) int maxRequestsPerSecond,
        @Min(1) @Max(50_000) int burstCapacity
) {
}
