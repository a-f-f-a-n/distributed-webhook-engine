package com.webhook.engine.port;

import com.webhook.engine.domain.DeliveryAttempt;
import com.webhook.engine.domain.WebhookEndpoint;
import com.webhook.engine.domain.WebhookEvent;

import java.util.List;
import java.util.Optional;

public interface WebhookRepositoryPort {

    void saveEndpoint(WebhookEndpoint endpoint);

    Optional<WebhookEndpoint> findEndpointById(String endpointId);

    void saveEvent(WebhookEvent event);

    Optional<WebhookEvent> findEventById(String eventId);

    void recordAttempt(DeliveryAttempt attempt);

    List<DeliveryAttempt> findAttemptsByEventId(String eventId);
}
