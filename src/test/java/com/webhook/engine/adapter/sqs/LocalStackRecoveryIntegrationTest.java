package com.webhook.engine.adapter.sqs;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.webhook.engine.adapter.dynamodb.DynamoDbWebhookRepositoryAdapter;
import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.support.MutableClock;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeDefinition;
import software.amazon.awssdk.services.dynamodb.model.CreateTableRequest;
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement;
import software.amazon.awssdk.services.dynamodb.model.KeyType;
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughput;
import software.amazon.awssdk.services.dynamodb.model.ScalarAttributeType;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.CreateQueueRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers(disabledWithoutDocker = true)
class LocalStackRecoveryIntegrationTest {

    @Container
    static final GenericContainer<?> LOCALSTACK = new GenericContainer<>("localstack/localstack:3.8")
            .withExposedPorts(4566)
            .withEnv("SERVICES", "sqs,dynamodb")
            .withEnv("DEFAULT_REGION", "us-east-1")
            .waitingFor(Wait.forHttp("/_localstack/health").forStatusCode(200));

    private static SqsClient sqsClient;
    private static DynamoDbClient dynamoDbClient;
    private static String mainQueueUrl;
    private static String dlqUrl;
    private static ObjectMapper objectMapper;

    @BeforeAll
    static void initAws() {
        URI endpoint = URI.create("http://" + LOCALSTACK.getHost() + ":" + LOCALSTACK.getMappedPort(4566));
        var creds = StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test"));

        sqsClient = SqsClient.builder()
                .endpointOverride(endpoint)
                .region(Region.US_EAST_1)
                .credentialsProvider(creds)
                .build();

        dynamoDbClient = DynamoDbClient.builder()
                .endpointOverride(endpoint)
                .region(Region.US_EAST_1)
                .credentialsProvider(creds)
                .build();

        mainQueueUrl = sqsClient.createQueue(CreateQueueRequest.builder().queueName("test-webhooks-queue").build()).queueUrl();
        dlqUrl = sqsClient.createQueue(CreateQueueRequest.builder().queueName("test-webhooks-dlq").build()).queueUrl();

        dynamoDbClient.createTable(CreateTableRequest.builder()
                .tableName("test_webhook_events")
                .keySchema(KeySchemaElement.builder().attributeName("eventId").keyType(KeyType.HASH).build())
                .attributeDefinitions(AttributeDefinition.builder().attributeName("eventId").attributeType(ScalarAttributeType.S).build())
                .provisionedThroughput(ProvisionedThroughput.builder().readCapacityUnits(5L).writeCapacityUnits(5L).build())
                .build());

        dynamoDbClient.createTable(CreateTableRequest.builder()
                .tableName("test_attempts")
                .keySchema(
                        KeySchemaElement.builder().attributeName("eventId").keyType(KeyType.HASH).build(),
                        KeySchemaElement.builder().attributeName("attemptKey").keyType(KeyType.RANGE).build())
                .attributeDefinitions(
                        AttributeDefinition.builder().attributeName("eventId").attributeType(ScalarAttributeType.S).build(),
                        AttributeDefinition.builder().attributeName("attemptKey").attributeType(ScalarAttributeType.S).build())
                .provisionedThroughput(ProvisionedThroughput.builder().readCapacityUnits(5L).writeCapacityUnits(5L).build())
                .build());

        objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
    }

    @Test
    void recoversUnacknowledgedMessageAfterSqsVisibilityTimeoutAndRoutesPoisonToDlq() throws Exception {
        SqsWebhookQueueAdapter queue = new SqsWebhookQueueAdapter(sqsClient, objectMapper, mainQueueUrl, dlqUrl, 2);
        WebhookEvent event = new WebhookEvent(
                "ls-evt-1", "ep-1", "order.created", "{\"id\":1}", Map.of(), 0,
                DeliveryStatus.PENDING, Instant.parse("2026-12-03T12:00:00Z"), null, null
        );
        queue.enqueue(event);

        // Worker 1 polls and crashes without acknowledging
        var firstPoll = queue.poll(10);
        assertEquals(1, firstPoll.size());
        assertEquals("ls-evt-1", firstPoll.getFirst().event().eventId());

        // Wait for 2s visibility timeout to expire -> Worker 2 recovers it
        Thread.sleep(2500);
        var secondPoll = queue.poll(10);
        assertEquals(1, secondPoll.size());
        assertEquals("ls-evt-1", secondPoll.getFirst().event().eventId());
        queue.acknowledge(secondPoll.getFirst().receiptHandle());

        // Poison pill message is routed to DLQ and deleted from main queue
        sqsClient.sendMessage(SendMessageRequest.builder()
                .queueUrl(mainQueueUrl)
                .messageBody("{not-valid-json")
                .build());
        assertTrue(queue.poll(10).isEmpty());
        var dlqMessages = sqsClient.receiveMessage(ReceiveMessageRequest.builder()
                .queueUrl(dlqUrl)
                .maxNumberOfMessages(5)
                .waitTimeSeconds(1)
                .build()).messages();
        assertEquals(1, dlqMessages.size());
        assertEquals("{not-valid-json", dlqMessages.getFirst().body());
    }

    @Test
    void enforcesDynamoDbLeaseFencingReplayGenerationAndAttemptHistory() {
        DynamoDbWebhookRepositoryAdapter repo = new DynamoDbWebhookRepositoryAdapter(
                dynamoDbClient, objectMapper, "test_endpoints", "test_webhook_events", "test_attempts");
        MutableClock clock = new MutableClock(Instant.parse("2026-12-03T12:00:00Z"));

        WebhookEvent v0 = new WebhookEvent(
                "ls-ddb-1", "ep-1", "ping", "{}", Map.of(), 0, 0, 0L,
                DeliveryStatus.PENDING, clock.instant(), null, null
        );
        repo.saveEvent(v0);

        var claimed = repo.tryClaimForDelivery(v0, clock.instant(), clock.instant().plusSeconds(30));
        assertTrue(claimed.isPresent());
        assertEquals(1L, claimed.get().version());

        // Concurrent worker cannot claim while lease is active
        assertTrue(repo.tryClaimForDelivery(v0, clock.instant(), clock.instant().plusSeconds(30)).isEmpty());

        // Stale v0 cannot transition state; fenced claimed (v1) transitions to DEAD_LETTER
        assertFalse(repo.transitionEventState(v0, v0.withDelivered()));
        WebhookEvent dead = claimed.get().withDeadLetter(1, "HTTP 500");
        assertTrue(repo.transitionEventState(claimed.get(), dead));
        repo.recordAttempt(new com.webhook.engine.domain.DeliveryAttempt(
                "ls-ddb-1", 0, 1, 500, false, "HTTP 500", Duration.ofMillis(10), clock.instant()));

        // Replay after 25 hours persists fresh generationStartedAt and preserves both generation attempts
        Instant replayAt = clock.instant().plus(Duration.ofHours(25));
        WebhookEvent replayed = dead.withReplay(replayAt);
        assertTrue(repo.transitionEventState(dead, replayed));
        WebhookEvent loaded = repo.findEventById("ls-ddb-1").orElseThrow();
        assertEquals(replayAt, loaded.generationStartedAt());
        assertEquals(1, loaded.replayGeneration());

        repo.recordAttempt(new com.webhook.engine.domain.DeliveryAttempt(
                "ls-ddb-1", 1, 1, 200, true, null, Duration.ofMillis(8), replayAt));
        var attempts = repo.findAttemptsByEventId("ls-ddb-1");
        assertEquals(2, attempts.size());
        assertEquals(0, attempts.get(0).replayGeneration());
        assertEquals(1, attempts.get(1).replayGeneration());
    }
}
