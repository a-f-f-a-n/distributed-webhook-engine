package com.webhook.engine.port;

import com.webhook.engine.domain.DeliveryAttempt;
import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEndpoint;
import com.webhook.engine.domain.WebhookEvent;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

public interface WebhookRepositoryPort {

    void saveEndpoint(WebhookEndpoint endpoint);

    Optional<WebhookEndpoint> findEndpointById(String endpointId);

    void saveEvent(WebhookEvent event);

    IdempotencyStorePort.AcquireResult ingestAtomically(
            WebhookEvent event,
            String tenantId,
            String idempotencyKey,
            String requestFingerprint,
            Duration idempotencyTtl,
            IdempotencyStorePort idempotencyStore,
            OutboxPort outbox);

    default IdempotencyStorePort.AcquireResult ingestAtomically(
            WebhookEvent event,
            String tenantId,
            String idempotencyKey,
            String requestFingerprint,
            Duration idempotencyTtl,
            IdempotencyStorePort idempotencyStore,
            OutboxPort outbox,
            String preSerializedEventJson) {
        return ingestAtomically(event, tenantId, idempotencyKey, requestFingerprint, idempotencyTtl, idempotencyStore, outbox);
    }

    boolean transitionEventState(WebhookEvent expectedCurrent, WebhookEvent next);

    boolean transitionWithAttempt(
            WebhookEvent expectedCurrent,
            WebhookEvent next,
            DeliveryAttempt attempt);

    default boolean transitionAndOutbox(
            WebhookEvent expectedCurrent,
            WebhookEvent next,
            OutboxPort.Destination destination,
            int delaySeconds,
            OutboxPort outbox) {
        return transitionAndOutbox(expectedCurrent, next, null, destination, delaySeconds, outbox);
    }

    boolean transitionAndOutbox(
            WebhookEvent expectedCurrent,
            WebhookEvent next,
            DeliveryAttempt attempt,
            OutboxPort.Destination destination,
            int delaySeconds,
            OutboxPort outbox);

    Optional<WebhookEvent> tryClaimForDelivery(
            WebhookEvent current,
            Instant now,
            Instant leaseUntil);

    Optional<WebhookEvent> findEventById(String eventId);

    List<WebhookEvent> findDeadLettersForTenant(String tenantId, String endpointIdFilter, int limit);

    default List<WebhookEvent> findStaleNonTerminalEvents(Instant staleCutoff, int limit) {
        return List.of();
    }

    void recordAttempt(DeliveryAttempt attempt);

    List<DeliveryAttempt> findAttemptsByEventId(String eventId);
}
