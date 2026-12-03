package com.webhook.engine.port;

import com.webhook.engine.domain.DeliveryAttempt;
import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEndpoint;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.IdempotencyStorePort;
import com.webhook.engine.port.OutboxPort;

import java.util.List;
import java.util.Optional;

public interface WebhookRepositoryPort {

    void saveEndpoint(WebhookEndpoint endpoint);

    Optional<WebhookEndpoint> findEndpointById(String endpointId);

    void saveEvent(WebhookEvent event);

    default IdempotencyStorePort.AcquireResult ingestAtomically(
            WebhookEvent event,
            String tenantId,
            String idempotencyKey,
            String requestFingerprint,
            java.time.Duration idempotencyTtl,
            IdempotencyStorePort idempotencyStore,
            OutboxPort outbox) {
        if (idempotencyKey != null && !idempotencyKey.isBlank()) {
            var res = idempotencyStore.tryAcquire(tenantId, idempotencyKey, requestFingerprint, event.eventId(), idempotencyTtl);
            if (res.outcome() != IdempotencyStorePort.Outcome.ACQUIRED) {
                return res;
            }
        }
        saveEvent(event);
        if (outbox != null) {
            outbox.append(OutboxPort.Destination.MAIN, 0, event);
        }
        return IdempotencyStorePort.AcquireResult.acquired();
    }

    boolean transitionEventState(WebhookEvent expectedCurrent, WebhookEvent next);

    default boolean transitionWithAttempt(
            WebhookEvent expectedCurrent,
            WebhookEvent next,
            DeliveryAttempt attempt) {
        if (!transitionEventState(expectedCurrent, next)) {
            return false;
        }
        if (attempt != null) {
            recordAttempt(attempt);
        }
        return true;
    }

    default boolean transitionAndOutbox(
            WebhookEvent expectedCurrent,
            WebhookEvent next,
            OutboxPort.Destination destination,
            int delaySeconds,
            OutboxPort outbox) {
        return transitionAndOutbox(expectedCurrent, next, null, destination, delaySeconds, outbox);
    }

    default boolean transitionAndOutbox(
            WebhookEvent expectedCurrent,
            WebhookEvent next,
            DeliveryAttempt attempt,
            OutboxPort.Destination destination,
            int delaySeconds,
            OutboxPort outbox) {
        if (!transitionEventState(expectedCurrent, next)) {
            return false;
        }
        if (attempt != null) {
            recordAttempt(attempt);
        }
        if (outbox != null) {
            outbox.append(destination, delaySeconds, next);
        }
        return true;
    }

    default Optional<WebhookEvent> tryClaimForDelivery(
            WebhookEvent current,
            java.time.Instant now,
            java.time.Instant leaseUntil) {
        return Optional.of(current.withLeaseClaim());
    }

    Optional<WebhookEvent> findEventById(String eventId);

    List<WebhookEvent> findEventsByStatus(DeliveryStatus status);

    void recordAttempt(DeliveryAttempt attempt);

    List<DeliveryAttempt> findAttemptsByEventId(String eventId);
}
