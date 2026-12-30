package com.webhook.engine.adapter.sqs;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEvent;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.CreateQueueRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

import java.net.URI;
import java.time.Instant;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers(disabledWithoutDocker = true)
class LocalStackRecoveryIntegrationTest {

    @Container
    static final GenericContainer<?> LOCALSTACK = new GenericContainer<>("localstack/localstack:3.8")
            .withExposedPorts(4566)
            .withEnv("SERVICES", "sqs")
            .withEnv("DEFAULT_REGION", "us-east-1")
            .waitingFor(Wait.forHttp("/_localstack/health").forStatusCode(200));

    private static SqsClient sqsClient;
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

        mainQueueUrl = sqsClient.createQueue(CreateQueueRequest.builder().queueName("test-webhooks-queue").build()).queueUrl();
        dlqUrl = sqsClient.createQueue(CreateQueueRequest.builder().queueName("test-webhooks-dlq").build()).queueUrl();

        objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
    }

    @org.junit.jupiter.api.AfterAll
    static void closeAws() {
        if (sqsClient != null) {
            sqsClient.close();
        }
    }

    @Test
    void recoversUnacknowledgedMessageAfterSqsVisibilityTimeoutAndRoutesPoisonToDlq() throws Exception {
        SqsWebhookQueueAdapter queue = new SqsWebhookQueueAdapter(sqsClient, objectMapper, mainQueueUrl, dlqUrl, 1);
        WebhookEvent event = new WebhookEvent(
                "ls-evt-1", "ep-1", "order.created", "{\"id\":1}", Map.of(), 0,
                DeliveryStatus.PENDING, Instant.parse("2026-12-03T12:00:00Z"), null, null
        );
        queue.enqueue(event);

        // Worker 1 polls and crashes without acknowledging
        var firstPoll = queue.poll(10);
        assertEquals(1, firstPoll.size());
        assertEquals("ls-evt-1", firstPoll.getFirst().event().eventId());

        // Wait for 1s visibility timeout to expire -> Worker 2 recovers it
        Thread.sleep(1100);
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
    void publishesMultipleLargePayloadsExceedingSingleBatchByteLimit() throws Exception {
        String largeBatchQueueUrl = sqsClient.createQueue(
                CreateQueueRequest.builder().queueName("test-webhooks-large-batch-queue").build()).queueUrl();
        SqsWebhookQueueAdapter queue = new SqsWebhookQueueAdapter(sqsClient, objectMapper, largeBatchQueueUrl, dlqUrl, 10);

        String largePayload = "{\"data\":\"" + "a".repeat(130 * 1024) + "\"}";
        java.util.List<com.webhook.engine.port.WebhookQueuePort.BatchEnqueueItem> items = new java.util.ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            WebhookEvent event = new WebhookEvent(
                    "ls-large-" + i, "ep-1", "order.large", largePayload, Map.of(), 0,
                    DeliveryStatus.PENDING, Instant.parse("2026-12-03T12:00:00Z"), null, null
            );
            String rawJson = objectMapper.writeValueAsString(event);
            items.add(new com.webhook.engine.port.WebhookQueuePort.BatchEnqueueItem(
                    "large-" + i, event, rawJson, com.webhook.engine.port.OutboxPort.Destination.MAIN, 0));
        }

        var result = queue.enqueueBatch(items);
        assertEquals(3, result.succeededIds().size());
        assertTrue(result.failedErrors().isEmpty());

        var polled = queue.poll(10);
        assertEquals(3, polled.size());
        queue.acknowledgeBatch(polled.stream()
                .map(com.webhook.engine.port.WebhookQueuePort.QueueMessage::receiptHandle)
                .toList());
    }
}
