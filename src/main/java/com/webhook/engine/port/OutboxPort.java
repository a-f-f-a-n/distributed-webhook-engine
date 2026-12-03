package com.webhook.engine.port;

import com.webhook.engine.domain.WebhookEvent;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

public interface OutboxPort {

    enum Destination {
        MAIN,
        DLQ
    }

    record OutboxEntry(
            long id,
            String eventId,
            Destination destination,
            int delaySeconds,
            WebhookEvent event,
            int attempts
    ) {
    }

    void append(Destination destination, int delaySeconds, WebhookEvent event);

    List<OutboxEntry> claimBatch(int limit, Duration leaseDuration);

    void markSent(long outboxId);

    void markFailed(long outboxId, Instant nextAvailableAt);

    default void markDead(long outboxId) {
    }

    default int replayFailedOutbox() {
        return 0;
    }

    default int replayFailedOutbox(String tenantId) {
        return 0;
    }

    default long countByStatus(String status) {
        return 0L;
    }

    default long countByStatus(String status, String tenantId) {
        return 0L;
    }
}
