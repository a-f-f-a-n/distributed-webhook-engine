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

    private static final int MAX_HEADER_KEY_LENGTH = 128;
    private static final int MAX_HEADER_VALUE_LENGTH = 2048;
    private static final int MAX_SERIALIZED_UTF8_BYTES = 200 * 1024;
    private static final int MAX_SQS_SERIALIZED_BYTES = 240 * 1024;

    private final WebhookRepositoryPort repository;
    private final WebhookDeliveryEngine deliveryEngine;
    private final UrlValidator urlValidator;
    private final SecretEncryptor secretEncryptor;
    private final OutboxPort outbox;
    private final java.time.Clock clock;
    private final com.fasterxml.jackson.databind.ObjectMapper objectMapper;

    public WebhookController(
            WebhookRepositoryPort repository,
            WebhookDeliveryEngine deliveryEngine,
            UrlValidator urlValidator,
            SecretEncryptor secretEncryptor,
            Optional<OutboxPort> outbox,
            java.time.Clock clock) {
        this(repository, deliveryEngine, urlValidator, secretEncryptor, outbox, clock,
                new com.fasterxml.jackson.databind.ObjectMapper()
                        .registerModule(new com.fasterxml.jackson.datatype.jsr310.JavaTimeModule()));
    }

    @org.springframework.beans.factory.annotation.Autowired
    public WebhookController(
            WebhookRepositoryPort repository,
            WebhookDeliveryEngine deliveryEngine,
            UrlValidator urlValidator,
            SecretEncryptor secretEncryptor,
            Optional<OutboxPort> outbox,
            java.time.Clock clock,
            com.fasterxml.jackson.databind.ObjectMapper objectMapper) {
        this.repository = repository;
        this.deliveryEngine = deliveryEngine;
        this.urlValidator = urlValidator;
        this.secretEncryptor = secretEncryptor;
        this.outbox = outbox.orElse(null);
        this.clock = clock;
        this.objectMapper = objectMapper;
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
                clock.instant()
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

    @org.springframework.web.bind.annotation.PatchMapping("/endpoints/{endpointId}")
    public ResponseEntity<EndpointResponse> updateEndpointStatus(
            @PathVariable String endpointId,
            @RequestParam("enabled") boolean enabled,
            HttpServletRequest httpRequest) {
        String tenantId = requireTenant(httpRequest);
        WebhookEndpoint existing = repository.findEndpointById(endpointId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Endpoint not found"));
        if (!tenantId.equals(existing.tenantId())) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Access denied");
        }
        WebhookEndpoint updated = new WebhookEndpoint(
                existing.id(),
                existing.tenantId(),
                existing.targetUrl(),
                existing.signingSecret(),
                enabled,
                existing.maxRequestsPerSecond(),
                existing.burstCapacity(),
                existing.createdAt()
        );
        repository.saveEndpoint(updated);
        deliveryEngine.invalidateEndpointCache(endpointId);
        return ResponseEntity.ok(EndpointResponse.from(updated));
    }

    @PostMapping("/webhooks/dispatch")
    public ResponseEntity<DispatchWebhookResponse> dispatch(
            @Valid @RequestBody DispatchWebhookRequest request,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            HttpServletRequest httpRequest) {
        String tenantId = requireTenant(httpRequest);
        WebhookEndpoint endpoint = repository.findEndpointById(request.endpointId())
                .filter(ep -> tenantId.equals(ep.tenantId()))
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Endpoint not found"));
        if (!endpoint.enabled()) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Endpoint is disabled");
        }

        int totalUtf8Bytes = request.payload().getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
        if (request.headers() != null) {
            for (Map.Entry<String, String> entry : request.headers().entrySet()) {
                String key = entry.getKey();
                String val = entry.getValue();
                if (key == null || key.isBlank() || key.length() > MAX_HEADER_KEY_LENGTH || containsControlChars(key)) {
                    throw new IllegalArgumentException("Invalid header key");
                }
                if (key.toLowerCase().startsWith("x-webhook-")) {
                    throw new IllegalArgumentException("Reserved header prefix X-Webhook- is not allowed");
                }
                if (val == null || val.length() > MAX_HEADER_VALUE_LENGTH || containsControlChars(val)) {
                    throw new IllegalArgumentException("Invalid header value for key: " + key);
                }
                totalUtf8Bytes += key.getBytes(java.nio.charset.StandardCharsets.UTF_8).length
                        + val.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
            }
        }
        if (totalUtf8Bytes > MAX_SERIALIZED_UTF8_BYTES) {
            throw new IllegalArgumentException("Payload and headers exceed maximum allowed size of 200 KiB");
        }

        WebhookEvent event = new WebhookEvent(
                UUID.randomUUID().toString(),
                endpoint.id(),
                request.eventType(),
                request.payload(),
                request.headers(),
                0,
                DeliveryStatus.PENDING,
                clock.instant(),
                null,
                null
        );
        try {
            if (objectMapper.writeValueAsBytes(event).length > MAX_SQS_SERIALIZED_BYTES) {
                throw new IllegalArgumentException(
                        "Serialized webhook event exceeds maximum allowed SQS message size of 240 KiB");
            }
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalArgumentException("Failed to serialize webhook event", e);
        }
        WebhookEvent submitted = deliveryEngine.submit(event, idempotencyKey);
        return ResponseEntity.accepted().body(new DispatchWebhookResponse(submitted.eventId(), submitted.status()));
    }

    private static boolean containsControlChars(String s) {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < 0x20 || c == 0x7F) {
                return true;
            }
        }
        return false;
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
    public ResponseEntity<com.webhook.engine.api.dto.OutboxReplayResponse> replayFailedOutbox(
            HttpServletRequest httpRequest) {
        String tenantId = requireTenant(httpRequest);
        if (outbox == null) {
            return ResponseEntity.ok(new com.webhook.engine.api.dto.OutboxReplayResponse(0, 0L));
        }
        int replayed = outbox.replayFailedOutbox(tenantId);
        long failedRemaining = outbox.countByStatus("FAILED", tenantId);
        return ResponseEntity.ok(new com.webhook.engine.api.dto.OutboxReplayResponse(replayed, failedRemaining));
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
