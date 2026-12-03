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

    private WebhookEvent sampleEvent() {
        return new WebhookEvent(
                "evt-1", "ep-1", "order.created", "{\"id\":1}",
                Map.of("X-Custom", "val"), 0, DeliveryStatus.PENDING,
                Instant.parse("2026-12-02T12:00:00Z"), null, null
        );
    }
}
