package com.webhook.engine.adapter.dynamodb;

import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemResponse;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DynamoDbIdempotencyStoreAdapterTest {

    @Test
    void acquiresFirstTimeAndRejectsOnConditionalCheckFailure() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        Clock clock = Clock.fixed(Instant.parse("2026-12-03T12:00:00Z"), ZoneOffset.UTC);
        DynamoDbIdempotencyStoreAdapter store =
                new DynamoDbIdempotencyStoreAdapter(client, "webhook_idempotency", clock);

        when(client.putItem(any(PutItemRequest.class)))
                .thenReturn(PutItemResponse.builder().build())
                .thenThrow(ConditionalCheckFailedException.builder().message("exists").build());

        assertTrue(store.tryAcquire("idem-1", Duration.ofHours(1)));
        assertFalse(store.tryAcquire("idem-1", Duration.ofHours(1)));
    }
}
