package com.webhook.engine.adapter.dynamodb;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.webhook.engine.domain.DeliveryAttempt;
import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEndpoint;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.WebhookRepositoryPort;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

public class DynamoDbWebhookRepositoryAdapter implements WebhookRepositoryPort {

    private final DynamoDbClient dynamoDbClient;
    private final ObjectMapper objectMapper;
    private final String endpointsTable;
    private final String eventsTable;
    private final String attemptsTable;

    public DynamoDbWebhookRepositoryAdapter(
            DynamoDbClient dynamoDbClient,
            ObjectMapper objectMapper,
            String endpointsTable,
            String eventsTable,
            String attemptsTable) {
        this.dynamoDbClient = Objects.requireNonNull(dynamoDbClient, "dynamoDbClient must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
        this.endpointsTable = Objects.requireNonNull(endpointsTable, "endpointsTable must not be null");
        this.eventsTable = Objects.requireNonNull(eventsTable, "eventsTable must not be null");
        this.attemptsTable = Objects.requireNonNull(attemptsTable, "attemptsTable must not be null");
    }

    @Override
    public void saveEndpoint(WebhookEndpoint endpoint) {
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("id", AttributeValue.fromS(endpoint.id()));
        item.put("tenantId", AttributeValue.fromS(endpoint.tenantId()));
        item.put("targetUrl", AttributeValue.fromS(endpoint.targetUrl()));
        item.put("signingSecret", AttributeValue.fromS(endpoint.signingSecret()));
        item.put("enabled", AttributeValue.fromBool(endpoint.enabled()));
        item.put("maxRequestsPerSecond", AttributeValue.fromN(Integer.toString(endpoint.maxRequestsPerSecond())));
        item.put("burstCapacity", AttributeValue.fromN(Integer.toString(endpoint.burstCapacity())));
        item.put("createdAt", AttributeValue.fromS(endpoint.createdAt().toString()));

        dynamoDbClient.putItem(PutItemRequest.builder()
                .tableName(endpointsTable)
                .item(item)
                .build());
    }

    @Override
    public Optional<WebhookEndpoint> findEndpointById(String endpointId) {
        GetItemResponse response = dynamoDbClient.getItem(GetItemRequest.builder()
                .tableName(endpointsTable)
                .key(Map.of("id", AttributeValue.fromS(endpointId)))
                .build());
        if (!response.hasItem() || response.item().isEmpty()) {
            return Optional.empty();
        }
        Map<String, AttributeValue> item = response.item();
        return Optional.of(new WebhookEndpoint(
                item.get("id").s(),
                item.get("tenantId").s(),
                item.get("targetUrl").s(),
                item.get("signingSecret").s(),
                Boolean.TRUE.equals(item.get("enabled").bool()),
                Integer.parseInt(item.get("maxRequestsPerSecond").n()),
                Integer.parseInt(item.get("burstCapacity").n()),
                Instant.parse(item.get("createdAt").s())
        ));
    }

    @Override
    public void saveEvent(WebhookEvent event) {
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("eventId", AttributeValue.fromS(event.eventId()));
        item.put("endpointId", AttributeValue.fromS(event.endpointId()));
        item.put("eventType", AttributeValue.fromS(event.eventType()));
        item.put("payload", AttributeValue.fromS(event.payload()));
        item.put("headers", AttributeValue.fromS(serializeHeaders(event.headers())));
        item.put("attemptCount", AttributeValue.fromN(Integer.toString(event.attemptCount())));
        item.put("replayGeneration", AttributeValue.fromN(Integer.toString(event.replayGeneration())));
        item.put("version", AttributeValue.fromN(Long.toString(event.version())));
        item.put("status", AttributeValue.fromS(event.status().name()));
        item.put("createdAt", AttributeValue.fromS(event.createdAt().toString()));
        item.put("generationStartedAt", AttributeValue.fromS(event.generationStartedAt().toString()));
        if (event.nextAttemptAt() != null) {
            item.put("nextAttemptAt", AttributeValue.fromS(event.nextAttemptAt().toString()));
        }
        if (event.lastError() != null) {
            item.put("lastError", AttributeValue.fromS(event.lastError()));
        }

        dynamoDbClient.putItem(PutItemRequest.builder()
                .tableName(eventsTable)
                .item(item)
                .build());
    }

    @Override
    public boolean transitionEventState(WebhookEvent expectedCurrent, WebhookEvent next) {
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("eventId", AttributeValue.fromS(next.eventId()));
        item.put("endpointId", AttributeValue.fromS(next.endpointId()));
        item.put("eventType", AttributeValue.fromS(next.eventType()));
        item.put("payload", AttributeValue.fromS(next.payload()));
        item.put("headers", AttributeValue.fromS(serializeHeaders(next.headers())));
        item.put("attemptCount", AttributeValue.fromN(Integer.toString(next.attemptCount())));
        item.put("replayGeneration", AttributeValue.fromN(Integer.toString(next.replayGeneration())));
        item.put("version", AttributeValue.fromN(Long.toString(next.version())));
        item.put("status", AttributeValue.fromS(next.status().name()));
        item.put("createdAt", AttributeValue.fromS(next.createdAt().toString()));
        item.put("generationStartedAt", AttributeValue.fromS(next.generationStartedAt().toString()));
        if (next.nextAttemptAt() != null) {
            item.put("nextAttemptAt", AttributeValue.fromS(next.nextAttemptAt().toString()));
        }
        if (next.lastError() != null) {
            item.put("lastError", AttributeValue.fromS(next.lastError()));
        }

        try {
            boolean isReplay = expectedCurrent.status() == DeliveryStatus.DEAD_LETTER
                    && next.status() == DeliveryStatus.PENDING
                    && next.replayGeneration() > expectedCurrent.replayGeneration();
            String cond = isReplay
                    ? "version = :expectedVer AND #st = :dlq"
                    : "version = :expectedVer AND #st <> :delivered AND #st <> :dlq";
            Map<String, AttributeValue> vals = isReplay
                    ? Map.of(
                            ":expectedVer", AttributeValue.fromN(Long.toString(expectedCurrent.version())),
                            ":dlq", AttributeValue.fromS(DeliveryStatus.DEAD_LETTER.name()))
                    : Map.of(
                            ":expectedVer", AttributeValue.fromN(Long.toString(expectedCurrent.version())),
                            ":delivered", AttributeValue.fromS(DeliveryStatus.DELIVERED.name()),
                            ":dlq", AttributeValue.fromS(DeliveryStatus.DEAD_LETTER.name()));
            dynamoDbClient.putItem(PutItemRequest.builder()
                    .tableName(eventsTable)
                    .item(item)
                    .conditionExpression(cond)
                    .expressionAttributeNames(Map.of("#st", "status"))
                    .expressionAttributeValues(vals)
                    .build());
            return true;
        } catch (software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException e) {
            return false;
        }
    }

    @Override
    public Optional<WebhookEvent> findEventById(String eventId) {
        GetItemResponse response = dynamoDbClient.getItem(GetItemRequest.builder()
                .tableName(eventsTable)
                .key(Map.of("eventId", AttributeValue.fromS(eventId)))
                .build());
        if (!response.hasItem() || response.item().isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(mapEvent(response.item()));
    }

    @Override
    public List<WebhookEvent> findEventsByStatus(DeliveryStatus status) {
        List<WebhookEvent> results = new java.util.ArrayList<>();
        Map<String, AttributeValue> lastKey = null;
        do {
            QueryRequest.Builder req = QueryRequest.builder()
                    .tableName(eventsTable)
                    .indexName("status-index")
                    .keyConditionExpression("#st = :status")
                    .expressionAttributeNames(Map.of("#st", "status"))
                    .expressionAttributeValues(Map.of(":status", AttributeValue.fromS(status.name())));
            if (lastKey != null && !lastKey.isEmpty()) {
                req.exclusiveStartKey(lastKey);
            }
            QueryResponse response = dynamoDbClient.query(req.build());
            response.items().stream().map(this::mapEvent).forEach(results::add);
            lastKey = response.hasLastEvaluatedKey() ? response.lastEvaluatedKey() : null;
        } while (lastKey != null && !lastKey.isEmpty());
        return results;
    }

    @Override
    public Optional<WebhookEvent> tryClaimForDelivery(
            WebhookEvent expected,
            Instant now,
            Instant leaseUntil) {
        try {
            dynamoDbClient.updateItem(software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest.builder()
                    .tableName(eventsTable)
                    .key(Map.of("eventId", AttributeValue.fromS(expected.eventId())))
                    .updateExpression("SET deliveryLeaseUntil = :lease, version = version + :one")
                    .conditionExpression("replayGeneration = :gen AND version = :ver AND (#st = :pending OR #st = :retry) AND (attribute_not_exists(deliveryLeaseUntil) OR deliveryLeaseUntil <= :now)")
                    .expressionAttributeNames(Map.of("#st", "status"))
                    .expressionAttributeValues(Map.of(
                            ":lease", AttributeValue.fromS(leaseUntil.toString()),
                            ":one", AttributeValue.fromN("1"),
                            ":gen", AttributeValue.fromN(Integer.toString(expected.replayGeneration())),
                            ":ver", AttributeValue.fromN(Long.toString(expected.version())),
                            ":pending", AttributeValue.fromS(DeliveryStatus.PENDING.name()),
                            ":retry", AttributeValue.fromS(DeliveryStatus.RETRY_SCHEDULED.name()),
                            ":now", AttributeValue.fromS(now.toString())
                    ))
                    .build());
            return Optional.of(expected.withLeaseClaim());
        } catch (software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException e) {
            return Optional.empty();
        }
    }

    private WebhookEvent mapEvent(Map<String, AttributeValue> item) {
        int replayGen = item.containsKey("replayGeneration")
                ? Integer.parseInt(item.get("replayGeneration").n())
                : 0;
        long version = item.containsKey("version")
                ? Long.parseLong(item.get("version").n())
                : 0L;
        Instant createdAt = Instant.parse(item.get("createdAt").s());
        Instant genStartedAt = item.containsKey("generationStartedAt")
                ? Instant.parse(item.get("generationStartedAt").s())
                : createdAt;
        return new WebhookEvent(
                item.get("eventId").s(),
                item.get("endpointId").s(),
                item.get("eventType").s(),
                item.get("payload").s(),
                deserializeHeaders(item.get("headers").s()),
                Integer.parseInt(item.get("attemptCount").n()),
                replayGen,
                version,
                DeliveryStatus.valueOf(item.get("status").s()),
                createdAt,
                genStartedAt,
                item.containsKey("nextAttemptAt") ? Instant.parse(item.get("nextAttemptAt").s()) : null,
                item.containsKey("lastError") ? item.get("lastError").s() : null
        );
    }

    @Override
    public void recordAttempt(DeliveryAttempt attempt) {
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("eventId", AttributeValue.fromS(attempt.eventId()));
        item.put("attemptKey", AttributeValue.fromS(
                String.format("%06d#%06d", attempt.replayGeneration(), attempt.attemptNumber())));
        item.put("replayGeneration", AttributeValue.fromN(Integer.toString(attempt.replayGeneration())));
        item.put("attemptNumber", AttributeValue.fromN(Integer.toString(attempt.attemptNumber())));
        item.put("httpStatusCode", AttributeValue.fromN(Integer.toString(attempt.httpStatusCode())));
        item.put("success", AttributeValue.fromBool(attempt.success()));
        item.put("latencyMs", AttributeValue.fromN(Long.toString(attempt.latency().toMillis())));
        item.put("attemptedAt", AttributeValue.fromS(attempt.attemptedAt().toString()));
        if (attempt.errorMessage() != null) {
            item.put("errorMessage", AttributeValue.fromS(attempt.errorMessage()));
        }

        dynamoDbClient.putItem(PutItemRequest.builder()
                .tableName(attemptsTable)
                .item(item)
                .build());
    }

    @Override
    public List<DeliveryAttempt> findAttemptsByEventId(String eventId) {
        List<DeliveryAttempt> attempts = new java.util.ArrayList<>();
        Map<String, AttributeValue> lastKey = null;
        do {
            QueryRequest.Builder req = QueryRequest.builder()
                    .tableName(attemptsTable)
                    .keyConditionExpression("eventId = :eid")
                    .expressionAttributeValues(Map.of(":eid", AttributeValue.fromS(eventId)));
            if (lastKey != null && !lastKey.isEmpty()) {
                req.exclusiveStartKey(lastKey);
            }
            QueryResponse response = dynamoDbClient.query(req.build());
            response.items().stream()
                    .map(item -> new DeliveryAttempt(
                            item.get("eventId").s(),
                            item.containsKey("replayGeneration") ? Integer.parseInt(item.get("replayGeneration").n()) : 0,
                            Integer.parseInt(item.get("attemptNumber").n()),
                            Integer.parseInt(item.get("httpStatusCode").n()),
                            Boolean.TRUE.equals(item.get("success").bool()),
                            item.containsKey("errorMessage") ? item.get("errorMessage").s() : null,
                            Duration.ofMillis(Long.parseLong(item.get("latencyMs").n())),
                            Instant.parse(item.get("attemptedAt").s())
                    ))
                    .forEach(attempts::add);
            lastKey = response.hasLastEvaluatedKey() ? response.lastEvaluatedKey() : null;
        } while (lastKey != null && !lastKey.isEmpty());
        return attempts;
    }

    private String serializeHeaders(Map<String, String> headers) {
        try {
            return objectMapper.writeValueAsString(headers);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize headers", e);
        }
    }

    private Map<String, String> deserializeHeaders(String json) {
        try {
            return objectMapper.readValue(json, new TypeReference<>() {});
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to deserialize headers", e);
        }
    }
}
