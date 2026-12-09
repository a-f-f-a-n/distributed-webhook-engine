package com.webhook.engine.domain;

import java.time.Instant;
import java.util.Objects;

public record WebhookEndpoint(
        String id,
        String tenantId,
        String targetUrl,
        String signingSecret,
        boolean enabled,
        int maxRequestsPerSecond,
        int burstCapacity,
        Instant createdAt
) {
    public WebhookEndpoint {
        Objects.requireNonNull(id, "id must not be null");
        Objects.requireNonNull(tenantId, "tenantId must not be null");
        Objects.requireNonNull(targetUrl, "targetUrl must not be null");
        Objects.requireNonNull(signingSecret, "signingSecret must not be null");
        if (maxRequestsPerSecond <= 0) {
            throw new IllegalArgumentException("maxRequestsPerSecond must be > 0");
        }
        if (burstCapacity <= 0) {
            throw new IllegalArgumentException("burstCapacity must be > 0");
        }
        if (createdAt == null) {
            createdAt = Instant.now();
        }
    }

    @Override
    public String toString() {
        return "WebhookEndpoint[id=" + id
                + ", tenantId=" + tenantId
                + ", targetUrl=" + targetUrl
                + ", signingSecret=[REDACTED]"
                + ", enabled=" + enabled
                + ", maxRequestsPerSecond=" + maxRequestsPerSecond
                + ", burstCapacity=" + burstCapacity
                + ", createdAt=" + createdAt + "]";
    }
}
