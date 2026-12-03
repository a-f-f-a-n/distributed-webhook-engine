package com.webhook.engine.adapter.sqs;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.WebhookQueuePort;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageBatchRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageBatchRequestEntry;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public class SqsWebhookQueueAdapter implements WebhookQueuePort {

    public static final int MAX_SQS_DELAY_SECONDS = 900;

    private final SqsClient sqsClient;
    private final ObjectMapper objectMapper;
    private final String queueUrl;
    private final String dlqUrl;

    public SqsWebhookQueueAdapter(SqsClient sqsClient, ObjectMapper objectMapper, String queueUrl, String dlqUrl) {
        this.sqsClient = Objects.requireNonNull(sqsClient, "sqsClient must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
        this.queueUrl = Objects.requireNonNull(queueUrl, "queueUrl must not be null");
        this.dlqUrl = Objects.requireNonNull(dlqUrl, "dlqUrl must not be null");
    }

    @Override
    public void enqueue(WebhookEvent event) {
        sendMessage(queueUrl, event, 0);
    }

    @Override
    public void enqueueDelayed(WebhookEvent event, Duration delay) {
        int delaySeconds = (int) Math.max(0, Math.min(MAX_SQS_DELAY_SECONDS, delay.toSeconds()));
        sendMessage(queueUrl, event, delaySeconds);
    }

    @Override
    public void enqueueDeadLetter(WebhookEvent event) {
        sendMessage(dlqUrl, event, 0);
    }

    @Override
    public List<WebhookEvent> poll(int maxMessages) {
        int capped = Math.max(1, Math.min(10, maxMessages));
        ReceiveMessageRequest request = ReceiveMessageRequest.builder()
                .queueUrl(queueUrl)
                .maxNumberOfMessages(capped)
                .waitTimeSeconds(1)
                .build();

        List<Message> messages = sqsClient.receiveMessage(request).messages();
        if (messages.isEmpty()) {
            return List.of();
        }
        List<WebhookEvent> events = new ArrayList<>(messages.size());
        List<DeleteMessageBatchRequestEntry> deleteEntries = new ArrayList<>(messages.size());
        for (int i = 0; i < messages.size(); i++) {
            Message msg = messages.get(i);
            events.add(deserialize(msg.body()));
            deleteEntries.add(DeleteMessageBatchRequestEntry.builder()
                    .id("msg-" + i)
                    .receiptHandle(msg.receiptHandle())
                    .build());
        }
        sqsClient.deleteMessageBatch(DeleteMessageBatchRequest.builder()
                .queueUrl(queueUrl)
                .entries(deleteEntries)
                .build());
        return events;
    }

    private void sendMessage(String targetQueueUrl, WebhookEvent event, int delaySeconds) {
        String body = serialize(event);
        SendMessageRequest.Builder builder = SendMessageRequest.builder()
                .queueUrl(targetQueueUrl)
                .messageBody(body);
        if (delaySeconds > 0) {
            builder.delaySeconds(delaySeconds);
        }
        sqsClient.sendMessage(builder.build());
    }

    private String serialize(WebhookEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize WebhookEvent: " + event.eventId(), e);
        }
    }

    private WebhookEvent deserialize(String json) {
        try {
            return objectMapper.readValue(json, WebhookEvent.class);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to deserialize WebhookEvent from SQS message", e);
        }
    }
}
