package com.webhook.engine.adapter.sqs;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.WebhookQueuePort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageBatchRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageBatchRequestEntry;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public class SqsWebhookQueueAdapter implements WebhookQueuePort {

    private static final Logger log = LoggerFactory.getLogger(SqsWebhookQueueAdapter.class);
    public static final int MAX_SQS_DELAY_SECONDS = 900;
    public static final int DEFAULT_VISIBILITY_TIMEOUT_SECONDS = 30;

    private final SqsClient sqsClient;
    private final ObjectMapper objectMapper;
    private final String queueUrl;
    private final String dlqUrl;
    private final int visibilityTimeoutSeconds;

    public SqsWebhookQueueAdapter(SqsClient sqsClient, ObjectMapper objectMapper, String queueUrl, String dlqUrl) {
        this(sqsClient, objectMapper, queueUrl, dlqUrl, DEFAULT_VISIBILITY_TIMEOUT_SECONDS);
    }

    public SqsWebhookQueueAdapter(
            SqsClient sqsClient,
            ObjectMapper objectMapper,
            String queueUrl,
            String dlqUrl,
            int visibilityTimeoutSeconds) {
        this.sqsClient = Objects.requireNonNull(sqsClient, "sqsClient must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
        this.queueUrl = Objects.requireNonNull(queueUrl, "queueUrl must not be null");
        this.dlqUrl = Objects.requireNonNull(dlqUrl, "dlqUrl must not be null");
        if (visibilityTimeoutSeconds <= 0) {
            throw new IllegalArgumentException("visibilityTimeoutSeconds must be > 0");
        }
        this.visibilityTimeoutSeconds = visibilityTimeoutSeconds;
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
    public List<QueueMessage> poll(int maxMessages) {
        int capped = Math.max(1, Math.min(10, maxMessages));
        ReceiveMessageRequest request = ReceiveMessageRequest.builder()
                .queueUrl(queueUrl)
                .maxNumberOfMessages(capped)
                .visibilityTimeout(visibilityTimeoutSeconds)
                .waitTimeSeconds(1)
                .build();

        List<Message> messages = sqsClient.receiveMessage(request).messages();
        if (messages.isEmpty()) {
            return List.of();
        }
        List<QueueMessage> valid = new ArrayList<>(messages.size());
        List<DeleteMessageBatchRequestEntry> poisonDeletes = new ArrayList<>();
        for (int i = 0; i < messages.size(); i++) {
            Message msg = messages.get(i);
            try {
                WebhookEvent event = objectMapper.readValue(msg.body(), WebhookEvent.class);
                valid.add(new QueueMessage(msg.receiptHandle(), event));
            } catch (JsonProcessingException e) {
                log.error("Malformed SQS message body (messageId={}); routing raw body to DLQ and deleting", msg.messageId(), e);
                try {
                    sqsClient.sendMessage(SendMessageRequest.builder()
                            .queueUrl(dlqUrl)
                            .messageBody(msg.body())
                            .build());
                    poisonDeletes.add(DeleteMessageBatchRequestEntry.builder()
                            .id("poison-" + i)
                            .receiptHandle(msg.receiptHandle())
                            .build());
                } catch (Exception dlqEx) {
                    log.error("Failed to route malformed SQS message {} to DLQ", msg.messageId(), dlqEx);
                }
            }
        }
        if (!poisonDeletes.isEmpty()) {
            sqsClient.deleteMessageBatch(DeleteMessageBatchRequest.builder()
                    .queueUrl(queueUrl)
                    .entries(poisonDeletes)
                    .build());
        }
        return valid;
    }

    @Override
    public void acknowledge(String receiptHandle) {
        if (receiptHandle == null || receiptHandle.isBlank()) {
            return;
        }
        sqsClient.deleteMessage(DeleteMessageRequest.builder()
                .queueUrl(queueUrl)
                .receiptHandle(receiptHandle)
                .build());
    }

    @Override
    public void acknowledgeBatch(List<String> receiptHandles) {
        if (receiptHandles == null || receiptHandles.isEmpty()) {
            return;
        }
        List<DeleteMessageBatchRequestEntry> entries = new ArrayList<>(receiptHandles.size());
        for (int i = 0; i < receiptHandles.size(); i++) {
            String handle = receiptHandles.get(i);
            if (handle != null && !handle.isBlank()) {
                entries.add(DeleteMessageBatchRequestEntry.builder()
                        .id("ack-" + i)
                        .receiptHandle(handle)
                        .build());
            }
        }
        for (int start = 0; start < entries.size(); start += 10) {
            List<DeleteMessageBatchRequestEntry> chunk = entries.subList(start, Math.min(start + 10, entries.size()));
            var response = sqsClient.deleteMessageBatch(DeleteMessageBatchRequest.builder()
                    .queueUrl(queueUrl)
                    .entries(chunk)
                    .build());
            if (response != null && response.hasFailed() && !response.failed().isEmpty()) {
                log.warn("Failed to delete {} SQS messages in batch: {}", response.failed().size(), response.failed());
            }
        }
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
}
