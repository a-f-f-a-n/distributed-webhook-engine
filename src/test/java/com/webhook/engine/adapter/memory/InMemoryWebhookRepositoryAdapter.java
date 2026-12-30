package com.webhook.engine.adapter.memory;

import com.webhook.engine.domain.DeliveryAttempt;
import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEndpoint;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.IdempotencyStorePort;
import com.webhook.engine.port.OutboxPort;
import com.webhook.engine.port.WebhookRepositoryPort;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class InMemoryWebhookRepositoryAdapter implements WebhookRepositoryPort {

    private final ConcurrentMap<String, WebhookEndpoint> endpoints = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, WebhookEvent> events = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Instant> deliveryLeases = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, List<DeliveryAttempt>> attempts = new ConcurrentHashMap<>();

    @Override
    public void saveEndpoint(WebhookEndpoint endpoint) {
        endpoints.put(endpoint.id(), endpoint);
    }

    @Override
    public Optional<WebhookEndpoint> findEndpointById(String endpointId) {
        return Optional.ofNullable(endpoints.get(endpointId));
    }

    @Override
    public void saveEvent(WebhookEvent event) {
        events.put(event.eventId(), event);
    }

    @Override
    public IdempotencyStorePort.AcquireResult ingestAtomically(
            WebhookEvent event,
            String tenantId,
            String idempotencyKey,
            String requestFingerprint,
            Duration idempotencyTtl,
            IdempotencyStorePort idempotencyStore,
            OutboxPort outbox) {
        if (idempotencyKey != null && !idempotencyKey.isBlank()) {
            Objects.requireNonNull(idempotencyStore, "idempotencyStore must not be null");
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

    @Override
    public Optional<WebhookEvent> tryClaimForDelivery(
            WebhookEvent expected,
            Instant now,
            Instant leaseUntil) {
        final WebhookEvent[] claimed = {null};
        events.computeIfPresent(expected.eventId(), (id, current) -> {
            if (current.status() == DeliveryStatus.DELIVERED || current.status() == DeliveryStatus.DEAD_LETTER) {
                return current;
            }
            if (current.replayGeneration() != expected.replayGeneration() || current.version() != expected.version()) {
                return current;
            }
            Instant activeLease = deliveryLeases.get(expected.eventId());
            if (activeLease != null && activeLease.isAfter(now)) {
                return current;
            }
            deliveryLeases.put(expected.eventId(), leaseUntil);
            WebhookEvent fenced = current.withLeaseClaim();
            claimed[0] = fenced;
            return fenced;
        });
        return Optional.ofNullable(claimed[0]);
    }

    @Override
    public boolean transitionEventState(WebhookEvent expectedCurrent, WebhookEvent next) {
        return transitionInternal(expectedCurrent, next, null, null, 0, null);
    }

    @Override
    public boolean transitionWithAttempt(
            WebhookEvent expectedCurrent,
            WebhookEvent next,
            DeliveryAttempt attempt) {
        return transitionInternal(expectedCurrent, next, attempt, null, 0, null);
    }

    @Override
    public boolean transitionAndOutbox(
            WebhookEvent expectedCurrent,
            WebhookEvent next,
            DeliveryAttempt attempt,
            OutboxPort.Destination destination,
            int delaySeconds,
            OutboxPort outbox) {
        return transitionInternal(expectedCurrent, next, attempt, destination, delaySeconds, outbox);
    }

    private boolean transitionInternal(
            WebhookEvent expectedCurrent,
            WebhookEvent next,
            DeliveryAttempt attempt,
            OutboxPort.Destination destination,
            int delaySeconds,
            OutboxPort outbox) {
        final boolean[] transitioned = {false};
        events.compute(expectedCurrent.eventId(), (id, current) -> {
            if (current == null) {
                return null;
            }
            boolean isValidReplay = current.status() == DeliveryStatus.DEAD_LETTER
                    && next.status() == DeliveryStatus.PENDING
                    && next.replayGeneration() > current.replayGeneration();
            if ((current.status() == DeliveryStatus.DELIVERED || current.status() == DeliveryStatus.DEAD_LETTER)
                    && !isValidReplay) {
                return current;
            }
            if (current.version() != expectedCurrent.version()) {
                return current;
            }
            deliveryLeases.remove(id);
            if (attempt != null) {
                recordAttempt(attempt);
            }
            if (outbox != null && destination != null) {
                outbox.append(destination, delaySeconds, next);
            }
            transitioned[0] = true;
            return next;
        });
        return transitioned[0];
    }

    @Override
    public Optional<WebhookEvent> findEventById(String eventId) {
        return Optional.ofNullable(events.get(eventId));
    }

    private List<WebhookEvent> findEventsByStatus(DeliveryStatus status) {
        return events.values().stream()
                .filter(e -> e.status() == status)
                .toList();
    }

    @Override
    public List<WebhookEvent> findDeadLettersForTenant(String tenantId, String endpointIdFilter, int limit) {
        Objects.requireNonNull(tenantId, "tenantId must not be null");
        if (limit <= 0) {
            return List.of();
        }
        return findEventsByStatus(DeliveryStatus.DEAD_LETTER).stream()
                .filter(e -> endpointIdFilter == null || endpointIdFilter.isBlank() || endpointIdFilter.equals(e.endpointId()))
                .filter(e -> findEndpointById(e.endpointId()).map(ep -> tenantId.equals(ep.tenantId())).orElse(false))
                .limit(limit)
                .toList();
    }

    @Override
    public List<WebhookEvent> findStaleNonTerminalEvents(Instant staleCutoff, int limit) {
        Objects.requireNonNull(staleCutoff, "staleCutoff must not be null");
        if (limit <= 0) {
            return List.of();
        }
        return events.values().stream()
                .filter(e -> e.status() == DeliveryStatus.PENDING || e.status() == DeliveryStatus.RETRY_SCHEDULED)
                .filter(e -> {
                    Instant dueAt = e.nextAttemptAt() != null ? e.nextAttemptAt() : e.generationStartedAt();
                    return !dueAt.isAfter(staleCutoff);
                })
                .filter(e -> {
                    Instant activeLease = deliveryLeases.get(e.eventId());
                    return activeLease == null || !activeLease.isAfter(staleCutoff);
                })
                .sorted(java.util.Comparator.comparing(
                        e -> e.nextAttemptAt() != null ? e.nextAttemptAt() : e.generationStartedAt()))
                .limit(limit)
                .toList();
    }

    @Override
    public void recordAttempt(DeliveryAttempt attempt) {
        attempts.computeIfAbsent(attempt.eventId(), k -> Collections.synchronizedList(new ArrayList<>()))
                .add(attempt);
    }

    @Override
    public List<DeliveryAttempt> findAttemptsByEventId(String eventId) {
        return List.copyOf(attempts.getOrDefault(eventId, List.of()));
    }
}
