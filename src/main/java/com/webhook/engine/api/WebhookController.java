package com.webhook.engine.api;

import com.webhook.engine.api.dto.CreateEndpointRequest;
import com.webhook.engine.api.dto.DispatchWebhookRequest;
import com.webhook.engine.api.dto.DispatchWebhookResponse;
import com.webhook.engine.api.dto.EndpointResponse;
import com.webhook.engine.domain.DeliveryAttempt;
import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEndpoint;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.OutboxPort;
import com.webhook.engine.port.WebhookRepositoryPort;
import com.webhook.engine.security.ApiKeyAuthFilter;
import com.webhook.engine.security.SecretEncryptor;
import com.webhook.engine.security.UrlValidator;
import com.webhook.engine.service.WebhookDeliveryEngine;
import jakarta.servlet.http.HttpServletRequest;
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
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1")
public class WebhookController {

    private final WebhookRepositoryPort repository;
    private final WebhookDeliveryEngine deliveryEngine;
    private final UrlValidator urlValidator;
    private final SecretEncryptor secretEncryptor;
    private final OutboxPort outbox;

    public WebhookController(
            WebhookRepositoryPort repository,
            WebhookDeliveryEngine deliveryEngine,
            UrlValidator urlValidator,
            SecretEncryptor secretEncryptor,
            Optional<OutboxPort> outbox) {
        this.repository = repository;
        this.deliveryEngine = deliveryEngine;
        this.urlValidator = urlValidator;
        this.secretEncryptor = secretEncryptor;
        this.outbox = outbox.orElse(null);
    }

    @PostMapping("/endpoints")
    public ResponseEntity<EndpointResponse> createEndpoint(
            @Valid @RequestBody CreateEndpointRequest request,
            HttpServletRequest httpRequest) {
        String tenantId = requireTenant(httpRequest);
        urlValidator.validate(request.targetUrl());

        WebhookEndpoint endpoint = new WebhookEndpoint(
                UUID.randomUUID().toString(),
                tenantId,
                request.targetUrl(),
                secretEncryptor.encrypt(request.signingSecret()),
                true,
                request.maxRequestsPerSecond(),
                request.burstCapacity(),
                Instant.now()
        );
        repository.saveEndpoint(endpoint);
        return ResponseEntity.status(HttpStatus.CREATED).body(EndpointResponse.from(endpoint));
    }

    @GetMapping("/endpoints/{endpointId}")
    public ResponseEntity<EndpointResponse> getEndpoint(
            @PathVariable String endpointId,
            HttpServletRequest httpRequest) {
        String tenantId = requireTenant(httpRequest);
        WebhookEndpoint endpoint = repository.findEndpointById(endpointId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Endpoint not found"));
        if (!tenantId.equals(endpoint.tenantId())) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Access denied");
        }
        return ResponseEntity.ok(EndpointResponse.from(endpoint));
    }

    @PostMapping("/webhooks/dispatch")
    public ResponseEntity<DispatchWebhookResponse> dispatch(
            @Valid @RequestBody DispatchWebhookRequest request,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            HttpServletRequest httpRequest) {
        String tenantId = requireTenant(httpRequest);
        WebhookEndpoint endpoint = repository.findEndpointById(request.endpointId())
                .orElseThrow(() -> new IllegalArgumentException("Unknown endpoint: " + request.endpointId()));
        if (!tenantId.equals(endpoint.tenantId())) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Access denied");
        }
        if (request.headers() != null) {
            for (String key : request.headers().keySet()) {
                if (key != null && key.toLowerCase().startsWith("x-webhook-")) {
                    throw new IllegalArgumentException("Reserved header prefix X-Webhook- is not allowed");
                }
            }
        }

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
    public ResponseEntity<WebhookEvent> getEvent(
            @PathVariable String eventId,
            HttpServletRequest httpRequest) {
        String tenantId = requireTenant(httpRequest);
        WebhookEvent event = repository.findEventById(eventId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Event not found"));
        enforceEventOwnership(tenantId, event);
        return ResponseEntity.ok(event);
    }

    @GetMapping("/webhooks/{eventId}/attempts")
    public List<DeliveryAttempt> getAttempts(
            @PathVariable String eventId,
            HttpServletRequest httpRequest) {
        String tenantId = requireTenant(httpRequest);
        WebhookEvent event = repository.findEventById(eventId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Event not found"));
        enforceEventOwnership(tenantId, event);
        return repository.findAttemptsByEventId(eventId);
    }

    @PostMapping("/dlq/replay")
    public ResponseEntity<Map<String, Integer>> replayDeadLetters(
            @RequestParam(value = "endpointId", required = false) String endpointId,
            HttpServletRequest httpRequest) {
        String tenantId = requireTenant(httpRequest);
        if (endpointId != null && !endpointId.isBlank()) {
            WebhookEndpoint endpoint = repository.findEndpointById(endpointId)
                    .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Endpoint not found"));
            if (!tenantId.equals(endpoint.tenantId())) {
                throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Access denied");
            }
        }
        int replayed = deliveryEngine.replayDeadLettersForTenant(tenantId, endpointId);
        return ResponseEntity.ok(Map.of("replayedCount", replayed));
    }

    @GetMapping("/outbox/stats")
    public ResponseEntity<Map<String, Long>> outboxStats(HttpServletRequest httpRequest) {
        String tenantId = requireTenant(httpRequest);
        if (outbox == null) {
            return ResponseEntity.ok(Map.of("pending", 0L, "failed", 0L, "sent", 0L));
        }
        return ResponseEntity.ok(Map.of(
                "pending", outbox.countByStatus("PENDING", tenantId),
                "failed", outbox.countByStatus("FAILED", tenantId),
                "sent", outbox.countByStatus("SENT", tenantId)
        ));
    }

    @PostMapping("/outbox/replay")
    public ResponseEntity<Map<String, Object>> replayFailedOutbox(HttpServletRequest httpRequest) {
        String tenantId = requireTenant(httpRequest);
        if (outbox == null) {
            return ResponseEntity.ok(Map.of("replayed", 0, "failedRemaining", 0L));
        }
        int replayed = outbox.replayFailedOutbox(tenantId);
        long failedRemaining = outbox.countByStatus("FAILED", tenantId);
        return ResponseEntity.ok(Map.of("replayed", replayed, "failedRemaining", failedRemaining));
    }

    private String requireTenant(HttpServletRequest request) {
        Object attr = request.getAttribute(ApiKeyAuthFilter.ATTR_TENANT_ID);
        if (attr instanceof String tenantId && !tenantId.isBlank()) {
            return tenantId;
        }
        throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Authentication required");
    }

    private void enforceEventOwnership(String tenantId, WebhookEvent event) {
        WebhookEndpoint endpoint = repository.findEndpointById(event.endpointId())
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Endpoint not found"));
        if (!tenantId.equals(endpoint.tenantId())) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Access denied");
        }
    }
}
