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
            String leaseToken,
            String tenantId
    ) {
        public OutboxEntry(
                long id,
                String eventId,
                Destination destination,
                int delaySeconds,
                WebhookEvent event,
                String rawPayloadJson,
                int attempts,
                String leaseToken) {
            this(id, eventId, destination, delaySeconds, event, rawPayloadJson, attempts, leaseToken, null);
        }

        public OutboxEntry(
                long id,
                String eventId,
                Destination destination,
                int delaySeconds,
                WebhookEvent event,
                int attempts,
                String leaseToken) {
            this(id, eventId, destination, delaySeconds, event, null, attempts, leaseToken, null);
        }
    }

    void append(Destination destination, int delaySeconds, WebhookEvent event);

    default void append(Destination destination, int delaySeconds, WebhookEvent event, String preSerializedJson) {
        append(destination, delaySeconds, event);
    }

    List<OutboxEntry> claimBatch(int limit, Duration leaseDuration);

    boolean markSent(long outboxId, String leaseToken);

    default int markSentBatch(List<Long> outboxIds, String leaseToken) {
        int updated = 0;
        for (Long id : outboxIds) {
            if (markSent(id, leaseToken)) {
                updated++;
            }
        }
        return updated;
    }

    boolean markFailed(long outboxId, String leaseToken, Instant nextAvailableAt);

    boolean markDead(long outboxId, String leaseToken);

    int replayFailedOutbox(String tenantId);

    long countByStatus(String status);

    long countByStatus(String status, String tenantId);

    int purgeSentOlderThan(Instant cutoff);
}
