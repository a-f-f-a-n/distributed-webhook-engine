package com.webhook.engine.adapter.dynamodb;

import com.webhook.engine.port.IdempotencyStorePort.Outcome;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemResponse;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DynamoDbIdempotencyStoreAdapterTest {

    @Test
    void acquiresFirstTimeAndDistinguishesReplayVsConflict() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        Clock clock = Clock.fixed(Instant.parse("2026-12-03T12:00:00Z"), ZoneOffset.UTC);
        DynamoDbIdempotencyStoreAdapter store =
                new DynamoDbIdempotencyStoreAdapter(client, "webhook_idempotency", clock);

        when(client.putItem(any(PutItemRequest.class)))
                .thenReturn(PutItemResponse.builder().build())
                .thenThrow(ConditionalCheckFailedException.builder().message("exists").build());

        when(client.getItem(any(GetItemRequest.class)))
                .thenReturn(GetItemResponse.builder().item(Map.of(
                        "fingerprint", AttributeValue.fromS("fp-1"),
                        "eventId", AttributeValue.fromS("evt-original")
                )).build());

        assertTrue(store.tryAcquire("idem-1", Duration.ofHours(1)));
        assertFalse(store.tryAcquire("idem-1", Duration.ofHours(1)));

        var replay = store.tryAcquire("tenant-a", "idem-1", "fp-1", "evt-new", Duration.ofHours(1));
        assertEquals(Outcome.REPLAY, replay.outcome());
        assertEquals("evt-original", replay.existingEventId());

        var conflict = store.tryAcquire("tenant-a", "idem-1", "fp-DIFFERENT", "evt-new", Duration.ofHours(1));
        assertEquals(Outcome.CONFLICT, conflict.outcome());
    }
}
