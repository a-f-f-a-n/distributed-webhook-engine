package com.webhook.engine.adapter.memory;

import com.webhook.engine.domain.DeliveryAttempt;
import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEndpoint;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.WebhookRepositoryPort;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class InMemoryWebhookRepositoryAdapter implements WebhookRepositoryPort {

    private final ConcurrentMap<String, WebhookEndpoint> endpoints = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, WebhookEvent> events = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, java.time.Instant> deliveryLeases = new ConcurrentHashMap<>();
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
    public Optional<WebhookEvent> tryClaimForDelivery(
            WebhookEvent expected,
            java.time.Instant now,
            java.time.Instant leaseUntil) {
        final WebhookEvent[] claimed = {null};
        events.computeIfPresent(expected.eventId(), (id, current) -> {
            if (current.status() == DeliveryStatus.DELIVERED || current.status() == DeliveryStatus.DEAD_LETTER) {
                return current;
            }
            if (current.replayGeneration() != expected.replayGeneration() || current.version() != expected.version()) {
                return current;
            }
            java.time.Instant activeLease = deliveryLeases.get(expected.eventId());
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
            com.webhook.engine.port.OutboxPort.Destination destination,
            int delaySeconds,
            com.webhook.engine.port.OutboxPort outbox) {
        return transitionInternal(expectedCurrent, next, attempt, destination, delaySeconds, outbox);
    }

    private boolean transitionInternal(
            WebhookEvent expectedCurrent,
            WebhookEvent next,
            DeliveryAttempt attempt,
            com.webhook.engine.port.OutboxPort.Destination destination,
            int delaySeconds,
            com.webhook.engine.port.OutboxPort outbox) {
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

    @Override
    public List<WebhookEvent> findEventsByStatus(DeliveryStatus status) {
        return events.values().stream()
                .filter(e -> e.status() == status)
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
