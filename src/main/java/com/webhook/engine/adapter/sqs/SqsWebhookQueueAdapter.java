package com.webhook.engine.adapter.sqs;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.WebhookQueuePort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.BatchRequestTooLongException;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityBatchRequest;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityBatchRequestEntry;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageBatchRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageBatchRequestEntry;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequestEntry;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import software.amazon.awssdk.services.sqs.model.SqsException;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class SqsWebhookQueueAdapter implements WebhookQueuePort {

    private static final Logger log = LoggerFactory.getLogger(SqsWebhookQueueAdapter.class);
    public static final int MAX_SQS_DELAY_SECONDS = 900;
    public static final int DEFAULT_VISIBILITY_TIMEOUT_SECONDS = 30;
    static final int DEFAULT_MAX_BATCH_BYTES = 250 * 1024;
    private static final int MAX_SQS_BATCH_SIZE = 10;
    private static final int MAX_VISIBILITY_TIMEOUT_SECONDS = 43_200;

    private record PreparedEntry(BatchEnqueueItem item, SendMessageBatchRequestEntry entry, int utf8Bytes) {}

    private final SqsClient sqsClient;
    private final ObjectMapper objectMapper;
    private final String queueUrl;
    private final String dlqUrl;
    private final int visibilityTimeoutSeconds;
    private final int maxBatchBytes;
    private final boolean fairQueueEnabled;

    public SqsWebhookQueueAdapter(SqsClient sqsClient, ObjectMapper objectMapper, String queueUrl, String dlqUrl) {
        this(sqsClient, objectMapper, queueUrl, dlqUrl, DEFAULT_VISIBILITY_TIMEOUT_SECONDS, DEFAULT_MAX_BATCH_BYTES, false);
    }

    public SqsWebhookQueueAdapter(
            SqsClient sqsClient,
            ObjectMapper objectMapper,
            String queueUrl,
            String dlqUrl,
            boolean fairQueueEnabled) {
        this(sqsClient, objectMapper, queueUrl, dlqUrl, DEFAULT_VISIBILITY_TIMEOUT_SECONDS, DEFAULT_MAX_BATCH_BYTES, fairQueueEnabled);
    }

    public SqsWebhookQueueAdapter(
            SqsClient sqsClient,
            ObjectMapper objectMapper,
            String queueUrl,
            String dlqUrl,
            int visibilityTimeoutSeconds) {
        this(sqsClient, objectMapper, queueUrl, dlqUrl, visibilityTimeoutSeconds, DEFAULT_MAX_BATCH_BYTES, false);
    }

    SqsWebhookQueueAdapter(
            SqsClient sqsClient,
            ObjectMapper objectMapper,
            String queueUrl,
            String dlqUrl,
            int visibilityTimeoutSeconds,
            int maxBatchBytes) {
        this(sqsClient, objectMapper, queueUrl, dlqUrl, visibilityTimeoutSeconds, maxBatchBytes, false);
    }

    SqsWebhookQueueAdapter(
            SqsClient sqsClient,
            ObjectMapper objectMapper,
            String queueUrl,
            String dlqUrl,
            int visibilityTimeoutSeconds,
            int maxBatchBytes,
            boolean fairQueueEnabled) {
        this.sqsClient = Objects.requireNonNull(sqsClient, "sqsClient must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
        this.queueUrl = Objects.requireNonNull(queueUrl, "queueUrl must not be null");
        this.dlqUrl = Objects.requireNonNull(dlqUrl, "dlqUrl must not be null");
        if (visibilityTimeoutSeconds <= 0) {
            throw new IllegalArgumentException("visibilityTimeoutSeconds must be > 0");
        }
        if (maxBatchBytes <= 0) {
            throw new IllegalArgumentException("maxBatchBytes must be > 0");
        }
        this.visibilityTimeoutSeconds = visibilityTimeoutSeconds;
        this.maxBatchBytes = maxBatchBytes;
        this.fairQueueEnabled = fairQueueEnabled;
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
    public BatchEnqueueResult enqueueBatch(List<BatchEnqueueItem> items) {
        if (items == null || items.isEmpty()) {
            return new BatchEnqueueResult(List.of(), Map.of());
        }
        List<String> succeeded = new ArrayList<>(items.size());
        Map<String, RuntimeException> failed = new LinkedHashMap<>();

        List<BatchEnqueueItem> mainItems = new ArrayList<>();
        List<BatchEnqueueItem> dlqItems = new ArrayList<>();
        for (BatchEnqueueItem item : items) {
            if (item.destination() == com.webhook.engine.port.OutboxPort.Destination.DLQ) {
                dlqItems.add(item);
            } else {
                mainItems.add(item);
            }
        }
        sendBatchForUrl(queueUrl, mainItems, true, succeeded, failed);
        sendBatchForUrl(dlqUrl, dlqItems, false, succeeded, failed);
        return new BatchEnqueueResult(succeeded, failed);
    }

    private void sendBatchForUrl(
            String targetQueueUrl,
            List<BatchEnqueueItem> items,
            boolean allowDelay,
            List<String> succeeded,
            Map<String, RuntimeException> failed) {
        List<PreparedEntry> prepared = new ArrayList<>(items.size());
        for (BatchEnqueueItem item : items) {
            try {
                String body = item.rawJson() != null ? item.rawJson() : serialize(item.event());
                int utf8Bytes = body.getBytes(StandardCharsets.UTF_8).length;
                SendMessageBatchRequestEntry.Builder entryBuilder = SendMessageBatchRequestEntry.builder()
                        .id(item.batchId())
                        .messageBody(body);
                if (allowDelay && item.delaySeconds() > 0) {
                    entryBuilder.delaySeconds(Math.min(MAX_SQS_DELAY_SECONDS, item.delaySeconds()));
                }
                String groupId = resolveMessageGroupId(targetQueueUrl, item.event(), item.tenantId());
                if (groupId != null) {
                    entryBuilder.messageGroupId(groupId);
                }
                prepared.add(new PreparedEntry(item, entryBuilder.build(), utf8Bytes));
            } catch (RuntimeException ex) {
                failed.put(item.batchId(), ex);
            }
        }
        List<PreparedEntry> currentBatch = new ArrayList<>(MAX_SQS_BATCH_SIZE);
        int currentBytes = 0;
        for (PreparedEntry pe : prepared) {
            if (!currentBatch.isEmpty()
                    && (currentBatch.size() >= MAX_SQS_BATCH_SIZE || currentBytes + pe.utf8Bytes() > maxBatchBytes)) {
                sendPreparedBatch(targetQueueUrl, currentBatch, succeeded, failed);
                currentBatch.clear();
                currentBytes = 0;
            }
            currentBatch.add(pe);
            currentBytes += pe.utf8Bytes();
        }
        if (!currentBatch.isEmpty()) {
            sendPreparedBatch(targetQueueUrl, currentBatch, succeeded, failed);
        }
    }

    private void sendPreparedBatch(
            String targetQueueUrl,
            List<PreparedEntry> batch,
            List<String> succeeded,
            Map<String, RuntimeException> failed) {
        List<SendMessageBatchRequestEntry> entries = batch.stream().map(PreparedEntry::entry).toList();
        try {
            var response = sqsClient.sendMessageBatch(SendMessageBatchRequest.builder()
                    .queueUrl(targetQueueUrl)
                    .entries(entries)
                    .build());
            if (response != null) {
                if (response.hasSuccessful()) {
                    response.successful().forEach(s -> succeeded.add(s.id()));
                }
                if (response.hasFailed()) {
                    response.failed().forEach(err -> {
                        int statusCode = Boolean.TRUE.equals(err.senderFault()) ? 400 : 500;
                        failed.put(err.id(), (SqsException) SqsException.builder()
                                .message(err.message())
                                .statusCode(statusCode)
                                .awsErrorDetails(AwsErrorDetails.builder()
                                        .errorCode(err.code())
                                        .errorMessage(err.message())
                                        .serviceName("SQS")
                                        .build())
                                .build());
                    });
                }
            }
        } catch (RuntimeException ex) {
            if (isBatchRequestTooLong(ex) && batch.size() > 1) {
                int mid = batch.size() / 2;
                sendPreparedBatch(targetQueueUrl, batch.subList(0, mid), succeeded, failed);
                sendPreparedBatch(targetQueueUrl, batch.subList(mid, batch.size()), succeeded, failed);
                return;
            }
            for (PreparedEntry pe : batch) {
                failed.put(pe.item().batchId(), ex);
            }
        }
    }

    private static boolean isBatchRequestTooLong(RuntimeException ex) {
        if (ex instanceof BatchRequestTooLongException) {
            return true;
        }
        if (ex instanceof SqsException sqsEx && sqsEx.awsErrorDetails() != null) {
            String code = sqsEx.awsErrorDetails().errorCode();
            return "AWS.SimpleQueueService.BatchRequestTooLong".equals(code)
                    || "BatchRequestTooLong".equals(code);
        }
        return false;
    }

    @Override
    public List<QueueMessage> poll(int maxMessages) {
        return poll(maxMessages, 1);
    }

    @Override
    public List<QueueMessage> poll(int maxMessages, int firstPageWaitSeconds) {
        if (maxMessages <= 0) {
            return List.of();
        }
        List<QueueMessage> valid = new ArrayList<>(Math.min(maxMessages, 32));
        int waitSeconds = Math.max(0, Math.min(20, firstPageWaitSeconds));
        while (valid.size() < maxMessages) {
            int remaining = maxMessages - valid.size();
            int capped = Math.min(MAX_SQS_BATCH_SIZE, remaining);
            ReceiveMessageRequest request = ReceiveMessageRequest.builder()
                    .queueUrl(queueUrl)
                    .maxNumberOfMessages(capped)
                    .visibilityTimeout(visibilityTimeoutSeconds)
                    .waitTimeSeconds(waitSeconds)
                    .build();
            waitSeconds = 0;

            List<Message> messages = sqsClient.receiveMessage(request).messages();
            if (messages.isEmpty()) {
                break;
            }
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
            if (messages.size() < capped) {
                break;
            }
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
        for (int start = 0; start < entries.size(); start += MAX_SQS_BATCH_SIZE) {
            List<DeleteMessageBatchRequestEntry> chunk =
                    entries.subList(start, Math.min(start + MAX_SQS_BATCH_SIZE, entries.size()));
            var response = sqsClient.deleteMessageBatch(DeleteMessageBatchRequest.builder()
                    .queueUrl(queueUrl)
                    .entries(chunk)
                    .build());
            if (response != null && response.hasFailed() && !response.failed().isEmpty()) {
                log.warn("Failed to delete {} SQS messages in batch: {}", response.failed().size(), response.failed());
            }
        }
    }

    @Override
    public boolean supportsVisibilityReschedule() {
        return true;
    }

    @Override
    public boolean rescheduleVisibility(String receiptHandle, int delaySeconds) {
        if (receiptHandle == null || receiptHandle.isBlank()) {
            return false;
        }
        int clamped = Math.max(1, Math.min(MAX_VISIBILITY_TIMEOUT_SECONDS, delaySeconds));
        try {
            sqsClient.changeMessageVisibility(ChangeMessageVisibilityRequest.builder()
                    .queueUrl(queueUrl)
                    .receiptHandle(receiptHandle)
                    .visibilityTimeout(clamped)
                    .build());
            return true;
        } catch (RuntimeException ex) {
            log.warn("Failed to reschedule SQS message visibility timeout: {}", ex.getMessage());
            return false;
        }
    }

    @Override
    public List<String> rescheduleVisibilityBatch(List<VisibilityChange> changes) {
        if (changes == null || changes.isEmpty()) {
            return List.of();
        }
        Map<String, Integer> deduped = new LinkedHashMap<>(changes.size());
        for (VisibilityChange change : changes) {
            if (change == null || change.receiptHandle() == null || change.receiptHandle().isBlank()) {
                continue;
            }
            int clamped = Math.max(1, Math.min(MAX_VISIBILITY_TIMEOUT_SECONDS, change.delaySeconds()));
            deduped.merge(change.receiptHandle(), clamped, Math::max);
        }
        if (deduped.isEmpty()) {
            return List.of();
        }
        List<Map.Entry<String, Integer>> entries = new ArrayList<>(deduped.entrySet());
        List<String> succeeded = new ArrayList<>(entries.size());
        for (int start = 0; start < entries.size(); start += MAX_SQS_BATCH_SIZE) {
            int end = Math.min(start + MAX_SQS_BATCH_SIZE, entries.size());
            List<ChangeMessageVisibilityBatchRequestEntry> batchEntries = new ArrayList<>(end - start);
            Map<String, String> handleById = new LinkedHashMap<>(end - start);
            for (int i = start; i < end; i++) {
                String id = "vis-" + (i - start);
                Map.Entry<String, Integer> entry = entries.get(i);
                handleById.put(id, entry.getKey());
                batchEntries.add(ChangeMessageVisibilityBatchRequestEntry.builder()
                        .id(id)
                        .receiptHandle(entry.getKey())
                        .visibilityTimeout(entry.getValue())
                        .build());
            }
            try {
                var response = sqsClient.changeMessageVisibilityBatch(ChangeMessageVisibilityBatchRequest.builder()
                        .queueUrl(queueUrl)
                        .entries(batchEntries)
                        .build());
                if (response != null) {
                    if (response.hasSuccessful()) {
                        for (var ok : response.successful()) {
                            String handle = handleById.get(ok.id());
                            if (handle != null) {
                                succeeded.add(handle);
                            }
                        }
                    }
                    if (response.hasFailed() && !response.failed().isEmpty()) {
                        log.warn("Failed to reschedule {} SQS message visibility timeouts in batch: {}",
                                response.failed().size(), response.failed());
                    }
                }
            } catch (RuntimeException ex) {
                log.warn("Failed to reschedule SQS message visibility batch of {}: {}",
                        batchEntries.size(), ex.getMessage());
            }
        }
        return succeeded;
    }

    private void sendMessage(String targetQueueUrl, WebhookEvent event, int delaySeconds) {
        String body = serialize(event);
        SendMessageRequest.Builder builder = SendMessageRequest.builder()
                .queueUrl(targetQueueUrl)
                .messageBody(body);
        if (delaySeconds > 0) {
            builder.delaySeconds(delaySeconds);
        }
        String groupId = resolveMessageGroupId(targetQueueUrl, event, null);
        if (groupId != null) {
            builder.messageGroupId(groupId);
        }
        sqsClient.sendMessage(builder.build());
    }

    private String resolveMessageGroupId(String targetQueueUrl, WebhookEvent event, String tenantId) {
        if (!fairQueueEnabled || !queueUrl.equals(targetQueueUrl)) {
            return null;
        }
        if (tenantId != null && !tenantId.isBlank()) {
            return tenantId;
        }
        if (event != null && event.endpointId() != null && !event.endpointId().isBlank()) {
            return event.endpointId();
        }
        return null;
    }

    private String serialize(WebhookEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize WebhookEvent: " + event.eventId(), e);
        }
    }
}
