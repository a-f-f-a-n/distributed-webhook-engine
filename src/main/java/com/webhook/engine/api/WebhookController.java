package com.webhook.engine.api;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.webhook.engine.api.dto.CreateEndpointRequest;
import com.webhook.engine.api.dto.DispatchWebhookRequest;
import com.webhook.engine.api.dto.DispatchWebhookResponse;
import com.webhook.engine.api.dto.EndpointResponse;
import com.webhook.engine.api.dto.OutboxReplayResponse;
import com.webhook.engine.domain.DeliveryAttempt;
import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEndpoint;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.EndpointCacheInvalidatorPort;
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
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1")
public class WebhookController {

    private static final int MAX_HEADER_KEY_LENGTH = 128;
    private static final int MAX_HEADER_VALUE_LENGTH = 2048;
    private static final int MAX_IDEMPOTENCY_KEY_LENGTH = 128;
    private static final int MAX_SERIALIZED_UTF8_BYTES = 200 * 1024;
    private static final int MAX_SQS_SERIALIZED_BYTES = 240 * 1024;
    private static final Set<String> RESTRICTED_HEADERS = Set.of(
            "host", "content-length", "transfer-encoding", "connection");

    private final WebhookRepositoryPort repository;
    private final WebhookDeliveryEngine deliveryEngine;
    private final UrlValidator urlValidator;
    private final SecretEncryptor secretEncryptor;
    private final OutboxPort outbox;
    private final Clock clock;
    private final ObjectMapper objectMapper;
    private final EndpointCacheInvalidatorPort cacheInvalidator;

    public WebhookController(
            WebhookRepositoryPort repository,
            WebhookDeliveryEngine deliveryEngine,
            UrlValidator urlValidator,
            SecretEncryptor secretEncryptor,
            OutboxPort outbox,
            Clock clock,
            ObjectMapper objectMapper,
            EndpointCacheInvalidatorPort cacheInvalidator) {
        this.repository = Objects.requireNonNull(repository);
        this.deliveryEngine = Objects.requireNonNull(deliveryEngine);
        this.urlValidator = Objects.requireNonNull(urlValidator);
        this.secretEncryptor = Objects.requireNonNull(secretEncryptor);
        this.outbox = Objects.requireNonNull(outbox);
        this.clock = Objects.requireNonNull(clock);
        this.objectMapper = Objects.requireNonNull(objectMapper);
        this.cacheInvalidator = Objects.requireNonNull(cacheInvalidator);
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
        WebhookEndpoint endpoint = requireOwnedEndpoint(tenantId, endpointId);
        return ResponseEntity.ok(EndpointResponse.from(endpoint));
    }

    @PatchMapping("/endpoints/{endpointId}")
    public ResponseEntity<EndpointResponse> updateEndpointStatus(
            @PathVariable String endpointId,
            @RequestParam("enabled") boolean enabled,
            HttpServletRequest httpRequest) {
        String tenantId = requireTenant(httpRequest);
        WebhookEndpoint existing = requireOwnedEndpoint(tenantId, endpointId);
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
        cacheInvalidator.publishInvalidation(endpointId);
        return ResponseEntity.ok(EndpointResponse.from(updated));
    }

    @PostMapping("/webhooks/dispatch")
    public ResponseEntity<DispatchWebhookResponse> dispatch(
            @Valid @RequestBody DispatchWebhookRequest request,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            HttpServletRequest httpRequest) {
        String tenantId = requireTenant(httpRequest);
        String normalizedIdempotencyKey = normalizeAndValidateIdempotencyKey(idempotencyKey);
        WebhookEndpoint endpoint = deliveryEngine.findEndpointCached(request.endpointId())
                .filter(ep -> tenantId.equals(ep.tenantId()))
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Endpoint not found"));
        if (!endpoint.enabled()) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Endpoint is disabled");
        }

        int totalUtf8Bytes = request.payload().getBytes(StandardCharsets.UTF_8).length;
        if (request.headers() != null) {
            for (Map.Entry<String, String> entry : request.headers().entrySet()) {
                String key = entry.getKey();
                String val = entry.getValue();
                if (!isValidHeaderName(key)) {
                    throw new IllegalArgumentException("Invalid header key");
                }
                String lowerKey = key.toLowerCase(Locale.ROOT);
                if (lowerKey.startsWith("x-webhook-") || RESTRICTED_HEADERS.contains(lowerKey)) {
                    throw new IllegalArgumentException("Header name is reserved or not allowed: " + key);
                }
                if (val == null || val.length() > MAX_HEADER_VALUE_LENGTH || containsControlChars(val)) {
                    throw new IllegalArgumentException("Invalid header value for key: " + key);
                }
                totalUtf8Bytes += key.getBytes(StandardCharsets.UTF_8).length
                        + val.getBytes(StandardCharsets.UTF_8).length;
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
        String serializedEvent;
        try {
            byte[] serializedBytes = objectMapper.writeValueAsBytes(event);
            if (serializedBytes.length > MAX_SQS_SERIALIZED_BYTES) {
                throw new IllegalArgumentException(
                        "Serialized webhook event exceeds maximum allowed SQS message size of 240 KiB");
            }
            serializedEvent = new String(serializedBytes, StandardCharsets.UTF_8);
        } catch (JsonProcessingException e) {
            throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR, "Failed to serialize webhook event", e);
        }
        WebhookEvent submitted = deliveryEngine.submit(event, normalizedIdempotencyKey, serializedEvent);
        return ResponseEntity.accepted().body(new DispatchWebhookResponse(submitted.eventId(), submitted.status()));
    }

    private static String normalizeAndValidateIdempotencyKey(String idempotencyKey) {
        if (idempotencyKey == null) {
            return null;
        }
        String trimmed = idempotencyKey.trim();
        if (trimmed.isEmpty()) {
            return null;
        }
        if (trimmed.length() > MAX_IDEMPOTENCY_KEY_LENGTH || containsControlChars(trimmed)) {
            throw new IllegalArgumentException("Invalid Idempotency-Key header");
        }
        return trimmed;
    }

    private static boolean isValidHeaderName(String key) {
        if (key.isEmpty() || key.length() > MAX_HEADER_KEY_LENGTH) {
            return false;
        }
        for (int i = 0; i < key.length(); i++) {
            char c = key.charAt(i);
            if (c <= 0x20 || c >= 0x7F || c == ':') {
                return false;
            }
        }
        return true;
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
        WebhookEvent event = requireOwnedEvent(tenantId, eventId);
        return ResponseEntity.ok(event);
    }

    @GetMapping("/webhooks/{eventId}/attempts")
    public List<DeliveryAttempt> getAttempts(
            @PathVariable String eventId,
            HttpServletRequest httpRequest) {
        String tenantId = requireTenant(httpRequest);
        requireOwnedEvent(tenantId, eventId);
        return repository.findAttemptsByEventId(eventId);
    }

    @PostMapping("/dlq/replay")
    public ResponseEntity<Map<String, Integer>> replayDeadLetters(
            @RequestParam(value = "endpointId", required = false) String endpointId,
            HttpServletRequest httpRequest) {
        String tenantId = requireTenant(httpRequest);
        String normalizedEndpointId = (endpointId != null && !endpointId.isBlank()) ? endpointId : null;
        if (normalizedEndpointId != null) {
            requireOwnedEndpoint(tenantId, normalizedEndpointId);
        }
        int replayed = deliveryEngine.replayDeadLettersForTenant(tenantId, normalizedEndpointId);
        return ResponseEntity.ok(Map.of("replayedCount", replayed));
    }

    @GetMapping("/outbox/stats")
    public ResponseEntity<Map<String, Long>> outboxStats(HttpServletRequest httpRequest) {
        String tenantId = requireTenant(httpRequest);
        return ResponseEntity.ok(Map.of(
                "pending", outbox.countByStatus("PENDING", tenantId),
                "failed", outbox.countByStatus("FAILED", tenantId),
                "sent", outbox.countByStatus("SENT", tenantId)
        ));
    }

    @PostMapping("/outbox/replay")
    public ResponseEntity<OutboxReplayResponse> replayFailedOutbox(HttpServletRequest httpRequest) {
        String tenantId = requireTenant(httpRequest);
        int replayed = outbox.replayFailedOutbox(tenantId);
        long failedRemaining = outbox.countByStatus("FAILED", tenantId);
        return ResponseEntity.ok(new OutboxReplayResponse(replayed, failedRemaining));
    }

    private String requireTenant(HttpServletRequest request) {
        Object attr = request.getAttribute(ApiKeyAuthFilter.ATTR_TENANT_ID);
        if (attr instanceof String tenantId && !tenantId.isBlank()) {
            return tenantId;
        }
        throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Authentication required");
    }

    private WebhookEndpoint requireOwnedEndpoint(String tenantId, String endpointId) {
        WebhookEndpoint endpoint = repository.findEndpointById(endpointId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Endpoint not found"));
        if (!tenantId.equals(endpoint.tenantId())) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Access denied");
        }
        return endpoint;
    }

    private WebhookEvent requireOwnedEvent(String tenantId, String eventId) {
        WebhookEvent event = repository.findEventById(eventId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Event not found"));
        requireOwnedEndpoint(tenantId, event.endpointId());
        return event;
    }
}
