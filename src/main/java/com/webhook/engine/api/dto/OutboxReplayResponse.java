package com.webhook.engine.api.dto;

public record OutboxReplayResponse(int replayed, long failedRemaining) {
}
