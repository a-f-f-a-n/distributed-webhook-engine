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
            String rawPayloadJson,
            int attempts,
            String leaseToken
    ) {
        public OutboxEntry(
                long id,
                String eventId,
                Destination destination,
                int delaySeconds,
                WebhookEvent event,
                int attempts) {
            this(id, eventId, destination, delaySeconds, event, null, attempts, null);
        }

        public OutboxEntry(
                long id,
                String eventId,
                Destination destination,
                int delaySeconds,
                WebhookEvent event,
                int attempts,
                String leaseToken) {
            this(id, eventId, destination, delaySeconds, event, null, attempts, leaseToken);
        }
    }

    void append(Destination destination, int delaySeconds, WebhookEvent event);

    List<OutboxEntry> claimBatch(int limit, Duration leaseDuration);

    void markSent(long outboxId);

    default boolean markSent(long outboxId, String leaseToken) {
        markSent(outboxId);
        return true;
    }

    void markFailed(long outboxId, Instant nextAvailableAt);

    default boolean markFailed(long outboxId, String leaseToken, Instant nextAvailableAt) {
        markFailed(outboxId, nextAvailableAt);
        return true;
    }

    default void markDead(long outboxId) {
    }

    default boolean markDead(long outboxId, String leaseToken) {
        markDead(outboxId);
        return true;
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

    default int purgeSentOlderThan(Instant cutoff) {
        return 0;
    }
}
