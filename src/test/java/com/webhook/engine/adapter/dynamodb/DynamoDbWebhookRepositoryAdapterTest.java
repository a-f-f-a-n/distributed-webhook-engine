package com.webhook.engine.adapter.dynamodb;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.webhook.engine.domain.DeliveryAttempt;
import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEndpoint;
import com.webhook.engine.domain.WebhookEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemResponse;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class DynamoDbWebhookRepositoryAdapterTest {

    private DynamoDbClient dynamoDbClient;
    private DynamoDbWebhookRepositoryAdapter adapter;

    @BeforeEach
    void setUp() {
        dynamoDbClient = mock(DynamoDbClient.class);
        adapter = new DynamoDbWebhookRepositoryAdapter(
                dynamoDbClient,
                new ObjectMapper(),
                "webhook_endpoints",
                "webhook_events",
                "webhook_delivery_attempts"
        );
        when(dynamoDbClient.putItem(any(PutItemRequest.class)))
                .thenReturn(PutItemResponse.builder().build());
    }

    @Test
    void savesAndFindsEndpoint() {
        WebhookEndpoint endpoint = new WebhookEndpoint(
                "ep-1", "tenant-a", "https://example.com/hook", "secret",
                true, 10, 20, Instant.parse("2026-12-02T12:00:00Z")
        );
        adapter.saveEndpoint(endpoint);

        ArgumentCaptor<PutItemRequest> captor = ArgumentCaptor.forClass(PutItemRequest.class);
        verify(dynamoDbClient).putItem(captor.capture());
        assertEquals("webhook_endpoints", captor.getValue().tableName());
        assertEquals("ep-1", captor.getValue().item().get("id").s());

        when(dynamoDbClient.getItem(any(GetItemRequest.class)))
                .thenReturn(GetItemResponse.builder().item(captor.getValue().item()).build());

        Optional<WebhookEndpoint> found = adapter.findEndpointById("ep-1");
        assertTrue(found.isPresent());
        assertEquals("https://example.com/hook", found.get().targetUrl());
    }

    @Test
    void savesEventAndQueriesAttempts() {
        WebhookEvent event = new WebhookEvent(
                "evt-1", "ep-1", "payment.succeeded", "{\"ok\":true}",
                Map.of("X-Trace", "abc"), 0, DeliveryStatus.PENDING,
                Instant.parse("2026-12-02T12:00:00Z"), null, null
        );
        adapter.saveEvent(event);

        ArgumentCaptor<PutItemRequest> eventCaptor = ArgumentCaptor.forClass(PutItemRequest.class);
        verify(dynamoDbClient).putItem(eventCaptor.capture());
        assertEquals("webhook_events", eventCaptor.getValue().tableName());

        DeliveryAttempt attempt = new DeliveryAttempt(
                "evt-1", 1, 200, true, null,
                Duration.ofMillis(45), Instant.parse("2026-12-02T12:00:01Z")
        );
        adapter.recordAttempt(attempt);

        when(dynamoDbClient.query(any(QueryRequest.class)))
                .thenReturn(QueryResponse.builder().items(Map.of(
                        "eventId", AttributeValue.fromS("evt-1"),
                        "attemptNumber", AttributeValue.fromN("1"),
                        "httpStatusCode", AttributeValue.fromN("200"),
                        "success", AttributeValue.fromBool(true),
                        "latencyMs", AttributeValue.fromN("45"),
                        "attemptedAt", AttributeValue.fromS("2026-12-02T12:00:01Z")
                )).build());

        List<DeliveryAttempt> attempts = adapter.findAttemptsByEventId("evt-1");
        assertEquals(1, attempts.size());
        assertEquals(200, attempts.getFirst().httpStatusCode());
    }

    @Test
    void queriesEventsByStatusUsingGsi() {
        when(dynamoDbClient.query(any(QueryRequest.class)))
                .thenReturn(QueryResponse.builder().items(Map.of(
                        "eventId", AttributeValue.fromS("evt-dlq"),
                        "endpointId", AttributeValue.fromS("ep-1"),
                        "eventType", AttributeValue.fromS("order.failed"),
                        "payload", AttributeValue.fromS("{}"),
                        "headers", AttributeValue.fromS("{}"),
                        "attemptCount", AttributeValue.fromN("5"),
                        "replayGeneration", AttributeValue.fromN("2"),
                        "version", AttributeValue.fromN("7"),
                        "status", AttributeValue.fromS("DEAD_LETTER"),
                        "createdAt", AttributeValue.fromS("2026-12-02T12:00:00Z")
                )).build());

        List<WebhookEvent> deadLetters = adapter.findEventsByStatus(DeliveryStatus.DEAD_LETTER);
        assertEquals(1, deadLetters.size());
        assertEquals("evt-dlq", deadLetters.getFirst().eventId());
        assertEquals(2, deadLetters.getFirst().replayGeneration());
        assertEquals(7L, deadLetters.getFirst().version());

        ArgumentCaptor<QueryRequest> queryCaptor = ArgumentCaptor.forClass(QueryRequest.class);
        verify(dynamoDbClient).query(queryCaptor.capture());
        assertEquals("status-index", queryCaptor.getValue().indexName());
    }

    @Test
    void claimsDeliveryConditionallyWithLease() {
        when(dynamoDbClient.updateItem(any(software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest.class)))
                .thenReturn(software.amazon.awssdk.services.dynamodb.model.UpdateItemResponse.builder().build())
                .thenThrow(software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException.builder().message("claimed").build());

        Instant now = Instant.parse("2026-12-02T12:00:00Z");
        WebhookEvent event = new WebhookEvent(
                "evt-1", "ep-1", "ping", "{}", Map.of(), 0, 0, 1L,
                DeliveryStatus.PENDING, now, now, null, null
        );
        Optional<WebhookEvent> claimed = adapter.tryClaimForDelivery(event, now, now.plusSeconds(30));
        assertTrue(claimed.isPresent());
        assertEquals(2L, claimed.get().version());
        org.junit.jupiter.api.Assertions.assertTrue(
                adapter.tryClaimForDelivery(event, now, now.plusSeconds(30)).isEmpty());
    }
}
