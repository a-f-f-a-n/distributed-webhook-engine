package com.webhook.engine.adapter.dynamodb;

import com.webhook.engine.port.IdempotencyStorePort;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;

public class DynamoDbIdempotencyStoreAdapter implements IdempotencyStorePort {

    private final DynamoDbClient dynamoDbClient;
    private final String tableName;
    private final Clock clock;

    public DynamoDbIdempotencyStoreAdapter(DynamoDbClient dynamoDbClient, String tableName, Clock clock) {
        this.dynamoDbClient = Objects.requireNonNull(dynamoDbClient, "dynamoDbClient must not be null");
        this.tableName = Objects.requireNonNull(tableName, "tableName must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    @Override
    public AcquireResult tryAcquire(
            String tenantId,
            String idempotencyKey,
            String requestFingerprint,
            String eventId,
            Duration ttl) {
        Objects.requireNonNull(tenantId, "tenantId must not be null");
        Objects.requireNonNull(idempotencyKey, "idempotencyKey must not be null");
        Objects.requireNonNull(requestFingerprint, "requestFingerprint must not be null");
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(ttl, "ttl must not be null");

        Instant now = clock.instant();
        long nowEpoch = now.getEpochSecond();
        long expiresAtEpoch = now.plus(ttl).getEpochSecond();
        String pk = tenantId + "#" + idempotencyKey;

        try {
            dynamoDbClient.putItem(PutItemRequest.builder()
                    .tableName(tableName)
                    .item(Map.of(
                            "pk", AttributeValue.fromS(pk),
                            "fingerprint", AttributeValue.fromS(requestFingerprint),
                            "eventId", AttributeValue.fromS(eventId),
                            "expiresAt", AttributeValue.fromN(Long.toString(expiresAtEpoch))
                    ))
                    .conditionExpression("attribute_not_exists(pk) OR expiresAt <= :now")
                    .expressionAttributeValues(Map.of(":now", AttributeValue.fromN(Long.toString(nowEpoch))))
                    .build());
            return AcquireResult.acquired();
        } catch (ConditionalCheckFailedException e) {
            var existing = dynamoDbClient.getItem(GetItemRequest.builder()
                    .tableName(tableName)
                    .key(Map.of("pk", AttributeValue.fromS(pk)))
                    .consistentRead(true)
                    .build());
            if (existing != null && existing.hasItem() && existing.item().containsKey("fingerprint")) {
                String existingFp = existing.item().get("fingerprint").s();
                if (requestFingerprint.equals(existingFp)) {
                    String existingEventId = existing.item().containsKey("eventId")
                            ? existing.item().get("eventId").s()
                            : eventId;
                    return AcquireResult.replay(existingEventId);
                }
            }
            return AcquireResult.conflict();
        }
    }
}
