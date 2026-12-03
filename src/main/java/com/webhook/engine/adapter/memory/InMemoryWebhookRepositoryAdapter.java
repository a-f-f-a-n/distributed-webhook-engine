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
    public boolean transitionEventState(WebhookEvent expectedCurrent, WebhookEvent next) {
        final boolean[] transitioned = {false};
        events.compute(expectedCurrent.eventId(), (id, current) -> {
            if (current == null) {
                return null;
            }
            if (current.status() == DeliveryStatus.DELIVERED || current.status() == DeliveryStatus.DEAD_LETTER) {
                if (next.status() != DeliveryStatus.PENDING) {
                    return current;
                }
            }
            if (current.version() != expectedCurrent.version()) {
                return current;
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
