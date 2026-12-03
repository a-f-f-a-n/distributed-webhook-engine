package com.webhook.engine.api.dto;

import com.webhook.engine.domain.WebhookEndpoint;

import java.time.Instant;

/**
 * Safe API response DTO that redacts the webhook signing secret.
 */
public record EndpointResponse(
        String id,
        String tenantId,
        String targetUrl,
        boolean enabled,
        int maxRequestsPerSecond,
        int burstCapacity,
        Instant createdAt
) {
    public static EndpointResponse from(WebhookEndpoint endpoint) {
        return new EndpointResponse(
                endpoint.id(),
                endpoint.tenantId(),
                endpoint.targetUrl(),
                endpoint.enabled(),
                endpoint.maxRequestsPerSecond(),
                endpoint.burstCapacity(),
                endpoint.createdAt()
        );
    }
}
