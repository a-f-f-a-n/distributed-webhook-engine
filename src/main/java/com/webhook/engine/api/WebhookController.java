package com.webhook.engine.api;

import com.webhook.engine.api.dto.CreateEndpointRequest;
import com.webhook.engine.api.dto.DispatchWebhookRequest;
import com.webhook.engine.api.dto.DispatchWebhookResponse;
import com.webhook.engine.domain.DeliveryAttempt;
import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEndpoint;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.WebhookRepositoryPort;
import com.webhook.engine.service.WebhookDeliveryEngine;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1")
public class WebhookController {

    private final WebhookRepositoryPort repository;
    private final WebhookDeliveryEngine deliveryEngine;

    public WebhookController(WebhookRepositoryPort repository, WebhookDeliveryEngine deliveryEngine) {
        this.repository = repository;
        this.deliveryEngine = deliveryEngine;
    }

    @PostMapping("/endpoints")
    public ResponseEntity<WebhookEndpoint> createEndpoint(@Valid @RequestBody CreateEndpointRequest request) {
        WebhookEndpoint endpoint = new WebhookEndpoint(
                UUID.randomUUID().toString(),
                request.tenantId(),
                request.targetUrl(),
                request.signingSecret(),
                true,
                request.maxRequestsPerSecond(),
                request.burstCapacity(),
                Instant.now()
        );
        repository.saveEndpoint(endpoint);
        return ResponseEntity.status(HttpStatus.CREATED).body(endpoint);
    }

    @GetMapping("/endpoints/{endpointId}")
    public ResponseEntity<WebhookEndpoint> getEndpoint(@PathVariable String endpointId) {
        return repository.findEndpointById(endpointId)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @PostMapping("/webhooks/dispatch")
    public ResponseEntity<DispatchWebhookResponse> dispatch(
            @Valid @RequestBody DispatchWebhookRequest request,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey) {
        WebhookEvent event = new WebhookEvent(
                UUID.randomUUID().toString(),
                request.endpointId(),
                request.eventType(),
                request.payload(),
                request.headers(),
                0,
                DeliveryStatus.PENDING,
                Instant.now(),
                null,
                null
        );
        WebhookEvent submitted = deliveryEngine.submit(event, idempotencyKey);
        return ResponseEntity.accepted().body(new DispatchWebhookResponse(submitted.eventId(), submitted.status()));
    }

    @GetMapping("/webhooks/{eventId}")
    public ResponseEntity<WebhookEvent> getEvent(@PathVariable String eventId) {
        return repository.findEventById(eventId)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @GetMapping("/webhooks/{eventId}/attempts")
    public List<DeliveryAttempt> getAttempts(@PathVariable String eventId) {
        return repository.findAttemptsByEventId(eventId);
    }

    @PostMapping("/dlq/replay")
    public ResponseEntity<Map<String, Integer>> replayDeadLetters(
            @RequestParam(value = "endpointId", required = false) String endpointId) {
        int replayed = deliveryEngine.replayDeadLetters(endpointId);
        return ResponseEntity.ok(Map.of("replayedCount", replayed));
    }
}
