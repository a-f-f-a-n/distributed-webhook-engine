package com.webhook.engine.adapter.sqs;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageBatchRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageResponse;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SqsWebhookQueueAdapterTest {

    private SqsClient sqsClient;
    private ObjectMapper objectMapper;
    private SqsWebhookQueueAdapter adapter;

    @BeforeEach
    void setUp() {
        sqsClient = mock(SqsClient.class);
        objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        adapter = new SqsWebhookQueueAdapter(
                sqsClient,
                objectMapper,
                "https://sqs.us-east-1.amazonaws.com/123456789012/webhooks",
                "https://sqs.us-east-1.amazonaws.com/123456789012/webhooks-dlq"
        );
        when(sqsClient.sendMessage(any(SendMessageRequest.class)))
                .thenReturn(SendMessageResponse.builder().messageId("msg-1").build());
    }

    @Test
    void enqueuesDelayedRetryCappedAt900Seconds() {
        WebhookEvent event = sampleEvent();
        adapter.enqueueDelayed(event, Duration.ofMinutes(30));

        ArgumentCaptor<SendMessageRequest> captor = ArgumentCaptor.forClass(SendMessageRequest.class);
        verify(sqsClient).sendMessage(captor.capture());

        assertEquals("https://sqs.us-east-1.amazonaws.com/123456789012/webhooks", captor.getValue().queueUrl());
        assertEquals(900, captor.getValue().delaySeconds());
    }

    @Test
    void enqueuesDeadLetterToDlqUrl() {
        WebhookEvent event = sampleEvent().withDeadLetter(5, "HTTP 503");
        adapter.enqueueDeadLetter(event);

        ArgumentCaptor<SendMessageRequest> captor = ArgumentCaptor.forClass(SendMessageRequest.class);
        verify(sqsClient).sendMessage(captor.capture());

        assertEquals("https://sqs.us-east-1.amazonaws.com/123456789012/webhooks-dlq", captor.getValue().queueUrl());
    }

    @Test
    void pollsWithoutDeletingUntilExplicitAcknowledge() throws Exception {
        WebhookEvent event = sampleEvent();
        String json = objectMapper.writeValueAsString(event);

        when(sqsClient.receiveMessage(any(ReceiveMessageRequest.class)))
                .thenReturn(ReceiveMessageResponse.builder()
                        .messages(Message.builder().body(json).receiptHandle("rh-123").build())
                        .build());

        List<com.webhook.engine.port.WebhookQueuePort.QueueMessage> polled = adapter.poll(5);

        assertEquals(1, polled.size());
        assertEquals(event.eventId(), polled.getFirst().event().eventId());
        assertEquals("rh-123", polled.getFirst().receiptHandle());

        // Not deleted until acknowledgeBatch is called
        adapter.acknowledgeBatch(List.of("rh-123"));
        ArgumentCaptor<DeleteMessageBatchRequest> deleteCaptor =
                ArgumentCaptor.forClass(DeleteMessageBatchRequest.class);
        verify(sqsClient).deleteMessageBatch(deleteCaptor.capture());
        assertEquals(1, deleteCaptor.getValue().entries().size());
        assertEquals("rh-123", deleteCaptor.getValue().entries().getFirst().receiptHandle());
    }

    @Test
    void routesMalformedJsonToDlqWithoutBlockingValidMessages() throws Exception {
        WebhookEvent validEvent = sampleEvent();
        String validJson = objectMapper.writeValueAsString(validEvent);

        when(sqsClient.receiveMessage(any(ReceiveMessageRequest.class)))
                .thenReturn(ReceiveMessageResponse.builder()
                        .messages(
                                Message.builder().messageId("bad-1").body("{invalid-json").receiptHandle("rh-bad").build(),
                                Message.builder().messageId("ok-1").body(validJson).receiptHandle("rh-ok").build()
                        )
                        .build());

        List<com.webhook.engine.port.WebhookQueuePort.QueueMessage> polled = adapter.poll(5);

        assertEquals(1, polled.size());
        assertEquals(validEvent.eventId(), polled.getFirst().event().eventId());

        ArgumentCaptor<DeleteMessageBatchRequest> deleteCaptor =
                ArgumentCaptor.forClass(DeleteMessageBatchRequest.class);
        verify(sqsClient).deleteMessageBatch(deleteCaptor.capture());
        assertEquals("rh-bad", deleteCaptor.getValue().entries().getFirst().receiptHandle());
    }

    @Test
    void enqueueBatchChunksByTenPassesRawJsonAndReportsPartialFailure() {
        List<com.webhook.engine.port.WebhookQueuePort.BatchEnqueueItem> items = new java.util.ArrayList<>();
        for (int i = 0; i < 12; i++) {
            items.add(new com.webhook.engine.port.WebhookQueuePort.BatchEnqueueItem(
                    "b-" + i, sampleEvent(), "{\"raw\":" + i + "}",
                    com.webhook.engine.port.OutboxPort.Destination.MAIN, i == 0 ? 5 : 0));
        }
        items.add(new com.webhook.engine.port.WebhookQueuePort.BatchEnqueueItem(
                "dlq-1", sampleEvent(), "{\"dlq\":true}",
                com.webhook.engine.port.OutboxPort.Destination.DLQ, 0));

        when(sqsClient.sendMessageBatch(any(software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest.class)))
                .thenAnswer(inv -> {
                    software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest req = inv.getArgument(0);
                    List<software.amazon.awssdk.services.sqs.model.SendMessageBatchResultEntry> ok = new java.util.ArrayList<>();
                    List<software.amazon.awssdk.services.sqs.model.BatchResultErrorEntry> fail = new java.util.ArrayList<>();
                    for (var e : req.entries()) {
                        if ("b-1".equals(e.id())) {
                            fail.add(software.amazon.awssdk.services.sqs.model.BatchResultErrorEntry.builder()
                                    .id(e.id()).code("InvalidParameter").senderFault(true).message("bad").build());
                        } else {
                            ok.add(software.amazon.awssdk.services.sqs.model.SendMessageBatchResultEntry.builder()
                                    .id(e.id()).messageId("m-" + e.id()).build());
                        }
                    }
                    return software.amazon.awssdk.services.sqs.model.SendMessageBatchResponse.builder()
                            .successful(ok).failed(fail).build();
                });

        var result = adapter.enqueueBatch(items);

        assertEquals(12, result.succeededIds().size());
        assertEquals(1, result.failedErrors().size());
        var sqsErr = (software.amazon.awssdk.services.sqs.model.SqsException) result.failedErrors().get("b-1");
        assertEquals(400, sqsErr.statusCode());
        assertEquals("InvalidParameter", sqsErr.awsErrorDetails().errorCode());

        ArgumentCaptor<software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest> captor =
                ArgumentCaptor.forClass(software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest.class);
        verify(sqsClient, org.mockito.Mockito.times(3)).sendMessageBatch(captor.capture());
        assertEquals(10, captor.getAllValues().get(0).entries().size());
        assertEquals("{\"raw\":0}", captor.getAllValues().get(0).entries().getFirst().messageBody());
        assertEquals(5, captor.getAllValues().get(0).entries().getFirst().delaySeconds());
        assertEquals(2, captor.getAllValues().get(1).entries().size());
        assertEquals(1, captor.getAllValues().get(2).entries().size());
        assertEquals("https://sqs.us-east-1.amazonaws.com/123456789012/webhooks-dlq",
                captor.getAllValues().get(2).queueUrl());
    }

    @Test
    void partitionsBatchesByUtf8ByteSizeAndIsolatesOversizedSoloEntry() {
        SqsWebhookQueueAdapter byteLimitedAdapter = new SqsWebhookQueueAdapter(
                sqsClient,
                objectMapper,
                "https://sqs.us-east-1.amazonaws.com/123456789012/webhooks",
                "https://sqs.us-east-1.amazonaws.com/123456789012/webhooks-dlq",
                30,
                100
        );
        String sixtyUtf8Bytes = "é".repeat(30); // 30 chars, 60 UTF-8 bytes
        String oversizedBody = "x".repeat(120);
        List<com.webhook.engine.port.WebhookQueuePort.BatchEnqueueItem> items = List.of(
                new com.webhook.engine.port.WebhookQueuePort.BatchEnqueueItem(
                        "u-1", sampleEvent(), sixtyUtf8Bytes, com.webhook.engine.port.OutboxPort.Destination.MAIN, 0),
                new com.webhook.engine.port.WebhookQueuePort.BatchEnqueueItem(
                        "u-2", sampleEvent(), sixtyUtf8Bytes, com.webhook.engine.port.OutboxPort.Destination.MAIN, 0),
                new com.webhook.engine.port.WebhookQueuePort.BatchEnqueueItem(
                        "u-big", sampleEvent(), oversizedBody, com.webhook.engine.port.OutboxPort.Destination.MAIN, 0),
                new com.webhook.engine.port.WebhookQueuePort.BatchEnqueueItem(
                        "u-small", sampleEvent(), "{}", com.webhook.engine.port.OutboxPort.Destination.MAIN, 0)
        );
        when(sqsClient.sendMessageBatch(any(software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest.class)))
                .thenAnswer(inv -> {
                    software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest req = inv.getArgument(0);
                    List<software.amazon.awssdk.services.sqs.model.SendMessageBatchResultEntry> ok = req.entries().stream()
                            .map(e -> software.amazon.awssdk.services.sqs.model.SendMessageBatchResultEntry.builder()
                                    .id(e.id()).messageId("m-" + e.id()).build())
                            .toList();
                    return software.amazon.awssdk.services.sqs.model.SendMessageBatchResponse.builder()
                            .successful(ok).build();
                });

        var result = byteLimitedAdapter.enqueueBatch(items);

        assertEquals(4, result.succeededIds().size());
        assertEquals(0, result.failedErrors().size());

        ArgumentCaptor<software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest> captor =
                ArgumentCaptor.forClass(software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest.class);
        verify(sqsClient, org.mockito.Mockito.times(4)).sendMessageBatch(captor.capture());
        assertEquals(List.of("u-1"), captor.getAllValues().get(0).entries().stream().map(e -> e.id()).toList());
        assertEquals(List.of("u-2"), captor.getAllValues().get(1).entries().stream().map(e -> e.id()).toList());
        assertEquals(List.of("u-big"), captor.getAllValues().get(2).entries().stream().map(e -> e.id()).toList());
        assertEquals(List.of("u-small"), captor.getAllValues().get(3).entries().stream().map(e -> e.id()).toList());
    }

    @Test
    void splitsBatchInHalfOnBatchRequestTooLongException() {
        List<com.webhook.engine.port.WebhookQueuePort.BatchEnqueueItem> items = List.of(
                new com.webhook.engine.port.WebhookQueuePort.BatchEnqueueItem(
                        "s-1", sampleEvent(), "{\"n\":1}", com.webhook.engine.port.OutboxPort.Destination.MAIN, 0),
                new com.webhook.engine.port.WebhookQueuePort.BatchEnqueueItem(
                        "s-2", sampleEvent(), "{\"n\":2}", com.webhook.engine.port.OutboxPort.Destination.MAIN, 0),
                new com.webhook.engine.port.WebhookQueuePort.BatchEnqueueItem(
                        "s-3", sampleEvent(), "{\"n\":3}", com.webhook.engine.port.OutboxPort.Destination.MAIN, 0),
                new com.webhook.engine.port.WebhookQueuePort.BatchEnqueueItem(
                        "s-4", sampleEvent(), "{\"n\":4}", com.webhook.engine.port.OutboxPort.Destination.MAIN, 0)
        );
        when(sqsClient.sendMessageBatch(any(software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest.class)))
                .thenAnswer(inv -> {
                    software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest req = inv.getArgument(0);
                    if (req.entries().size() > 2) {
                        throw software.amazon.awssdk.services.sqs.model.BatchRequestTooLongException.builder()
                                .statusCode(400)
                                .message("too long")
                                .build();
                    }
                    List<software.amazon.awssdk.services.sqs.model.SendMessageBatchResultEntry> ok = req.entries().stream()
                            .map(e -> software.amazon.awssdk.services.sqs.model.SendMessageBatchResultEntry.builder()
                                    .id(e.id()).messageId("m-" + e.id()).build())
                            .toList();
                    return software.amazon.awssdk.services.sqs.model.SendMessageBatchResponse.builder()
                            .successful(ok).build();
                });

        var result = adapter.enqueueBatch(items);

        assertEquals(4, result.succeededIds().size());
        assertEquals(0, result.failedErrors().size());

        ArgumentCaptor<software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest> captor =
                ArgumentCaptor.forClass(software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest.class);
        verify(sqsClient, org.mockito.Mockito.times(3)).sendMessageBatch(captor.capture());
        assertEquals(4, captor.getAllValues().get(0).entries().size());
        assertEquals(2, captor.getAllValues().get(1).entries().size());
        assertEquals(2, captor.getAllValues().get(2).entries().size());
    }

    @Test
    void pollsMultiplePagesUpToRequestedMaxMessages() throws Exception {
        String validJson = objectMapper.writeValueAsString(sampleEvent());
        java.util.function.Function<Integer, List<Message>> page = count -> {
            List<Message> list = new java.util.ArrayList<>();
            for (int i = 0; i < count; i++) {
                list.add(Message.builder().body(validJson).receiptHandle("rh-" + i).build());
            }
            return list;
        };
        when(sqsClient.receiveMessage(any(ReceiveMessageRequest.class)))
                .thenReturn(ReceiveMessageResponse.builder().messages(page.apply(10)).build())
                .thenReturn(ReceiveMessageResponse.builder().messages(page.apply(10)).build())
                .thenReturn(ReceiveMessageResponse.builder().messages(page.apply(5)).build());

        var polled = adapter.poll(25);
        assertEquals(25, polled.size());

        ArgumentCaptor<ReceiveMessageRequest> captor = ArgumentCaptor.forClass(ReceiveMessageRequest.class);
        verify(sqsClient, org.mockito.Mockito.times(3)).receiveMessage(captor.capture());
        assertEquals(1, captor.getAllValues().get(0).waitTimeSeconds());
        assertEquals(0, captor.getAllValues().get(1).waitTimeSeconds());
        assertEquals(5, captor.getAllValues().get(2).maxNumberOfMessages());
    }

    @Test
    void reschedulesVisibilityTimeoutClampingBounds() {
        org.junit.jupiter.api.Assertions.assertFalse(adapter.rescheduleVisibility("", 10));
        org.junit.jupiter.api.Assertions.assertTrue(adapter.rescheduleVisibility("rh-vis", 0));

        ArgumentCaptor<software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityRequest> captor =
                ArgumentCaptor.forClass(software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityRequest.class);
        verify(sqsClient).changeMessageVisibility(captor.capture());
        assertEquals("rh-vis", captor.getValue().receiptHandle());
        assertEquals(1, captor.getValue().visibilityTimeout());
    }

    @Test
    void reschedulesVisibilityBatchChunksDeduplicatesAndHandlesPartialFailures() {
        org.junit.jupiter.api.Assertions.assertTrue(adapter.supportsVisibilityReschedule());
        List<com.webhook.engine.port.WebhookQueuePort.VisibilityChange> changes = new java.util.ArrayList<>();
        changes.add(new com.webhook.engine.port.WebhookQueuePort.VisibilityChange("rh-0", 2));
        changes.add(new com.webhook.engine.port.WebhookQueuePort.VisibilityChange("rh-0", 15)); // duplicate -> keep max 15
        changes.add(new com.webhook.engine.port.WebhookQueuePort.VisibilityChange(" ", 5)); // blank ignored
        for (int i = 1; i < 12; i++) {
            changes.add(new com.webhook.engine.port.WebhookQueuePort.VisibilityChange("rh-" + i, i == 1 ? 0 : (i == 2 ? 99999 : i)));
        }

        when(sqsClient.changeMessageVisibilityBatch(
                any(software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityBatchRequest.class)))
                .thenAnswer(inv -> {
                    software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityBatchRequest req = inv.getArgument(0);
                    List<software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityBatchResultEntry> ok = new java.util.ArrayList<>();
                    List<software.amazon.awssdk.services.sqs.model.BatchResultErrorEntry> fail = new java.util.ArrayList<>();
                    for (var e : req.entries()) {
                        if ("rh-3".equals(e.receiptHandle())) {
                            fail.add(software.amazon.awssdk.services.sqs.model.BatchResultErrorEntry.builder()
                                    .id(e.id()).code("ReceiptHandleIsInvalid").senderFault(true).message("bad").build());
                        } else {
                            ok.add(software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityBatchResultEntry.builder()
                                    .id(e.id()).build());
                        }
                    }
                    return software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityBatchResponse.builder()
                            .successful(ok).failed(fail).build();
                });

        List<String> succeeded = adapter.rescheduleVisibilityBatch(changes);
        assertEquals(11, succeeded.size());
        org.junit.jupiter.api.Assertions.assertFalse(succeeded.contains("rh-3"));

        ArgumentCaptor<software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityBatchRequest> captor =
                ArgumentCaptor.forClass(software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityBatchRequest.class);
        verify(sqsClient, org.mockito.Mockito.times(2)).changeMessageVisibilityBatch(captor.capture());
        var first = captor.getAllValues().get(0).entries();
        assertEquals(10, first.size());
        assertEquals(15, first.get(0).visibilityTimeout());
        assertEquals(1, first.get(1).visibilityTimeout());
        assertEquals(43_200, first.get(2).visibilityTimeout());
        assertEquals(2, captor.getAllValues().get(1).entries().size());
    }

    @Test
    void setsMessageGroupIdOnlyOnMainQueueWhenFairQueueEnabled() {
        WebhookEvent event = sampleEvent();
        // Disabled by default -> omitted
        adapter.enqueue(event);
        ArgumentCaptor<SendMessageRequest> disabledCaptor = ArgumentCaptor.forClass(SendMessageRequest.class);
        verify(sqsClient).sendMessage(disabledCaptor.capture());
        org.junit.jupiter.api.Assertions.assertNull(disabledCaptor.getValue().messageGroupId());

        // Enabled -> set to endpointId on main queue, omitted on DLQ (both single and batch)
        SqsClient fairClient = mock(SqsClient.class);
        when(fairClient.sendMessage(any(SendMessageRequest.class)))
                .thenReturn(SendMessageResponse.builder().messageId("m-1").build());
        when(fairClient.sendMessageBatch(any(software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest.class)))
                .thenReturn(software.amazon.awssdk.services.sqs.model.SendMessageBatchResponse.builder().build());

        SqsWebhookQueueAdapter fairAdapter = new SqsWebhookQueueAdapter(
                fairClient,
                objectMapper,
                "https://sqs.us-east-1.amazonaws.com/123456789012/webhooks",
                "https://sqs.us-east-1.amazonaws.com/123456789012/webhooks-dlq",
                true
        );
        fairAdapter.enqueue(event);
        fairAdapter.enqueueDeadLetter(event);

        ArgumentCaptor<SendMessageRequest> singleCaptor = ArgumentCaptor.forClass(SendMessageRequest.class);
        verify(fairClient, org.mockito.Mockito.times(2)).sendMessage(singleCaptor.capture());
        assertEquals("ep-1", singleCaptor.getAllValues().get(0).messageGroupId());
        org.junit.jupiter.api.Assertions.assertNull(singleCaptor.getAllValues().get(1).messageGroupId());

        fairAdapter.enqueueBatch(List.of(
                new com.webhook.engine.port.WebhookQueuePort.BatchEnqueueItem(
                        "main-1", event, "{}", com.webhook.engine.port.OutboxPort.Destination.MAIN, 0),
                new com.webhook.engine.port.WebhookQueuePort.BatchEnqueueItem(
                        "main-tenant", event, "{}", com.webhook.engine.port.OutboxPort.Destination.MAIN, 0, "tenant-42"),
                new com.webhook.engine.port.WebhookQueuePort.BatchEnqueueItem(
                        "dlq-1", event, "{}", com.webhook.engine.port.OutboxPort.Destination.DLQ, 0, "tenant-42")
        ));
        ArgumentCaptor<software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest> batchCaptor =
                ArgumentCaptor.forClass(software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest.class);
        verify(fairClient, org.mockito.Mockito.times(2)).sendMessageBatch(batchCaptor.capture());
        assertEquals("ep-1", batchCaptor.getAllValues().get(0).entries().get(0).messageGroupId());
        assertEquals("tenant-42", batchCaptor.getAllValues().get(0).entries().get(1).messageGroupId());
        org.junit.jupiter.api.Assertions.assertNull(batchCaptor.getAllValues().get(1).entries().getFirst().messageGroupId());
    }

    private WebhookEvent sampleEvent() {
        return new WebhookEvent(
                "evt-1", "ep-1", "order.created", "{\"id\":1}",
                Map.of("X-Custom", "val"), 0, DeliveryStatus.PENDING,
                Instant.parse("2026-12-02T12:00:00Z"), null, null
        );
    }
}
