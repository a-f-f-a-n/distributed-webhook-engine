package com.webhook.engine.port;

import com.webhook.engine.domain.WebhookEvent;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public interface WebhookQueuePort {

    record QueueMessage(String receiptHandle, WebhookEvent event) {
    }

    record BatchEnqueueItem(
            String batchId,
            WebhookEvent event,
            String rawJson,
            OutboxPort.Destination destination,
            int delaySeconds,
            String tenantId) {
        public BatchEnqueueItem(
                String batchId,
                WebhookEvent event,
                String rawJson,
                OutboxPort.Destination destination,
                int delaySeconds) {
            this(batchId, event, rawJson, destination, delaySeconds, null);
        }
    }

    record BatchEnqueueResult(
            List<String> succeededIds,
            Map<String, RuntimeException> failedErrors) {
    }

    void enqueue(WebhookEvent event);

    void enqueueDelayed(WebhookEvent event, Duration delay);

    void enqueueDeadLetter(WebhookEvent event);

    default BatchEnqueueResult enqueueBatch(List<BatchEnqueueItem> items) {
        List<String> succeeded = new ArrayList<>(items.size());
        Map<String, RuntimeException> failed = new LinkedHashMap<>();
        for (BatchEnqueueItem item : items) {
            try {
                if (item.destination() == OutboxPort.Destination.DLQ) {
                    enqueueDeadLetter(item.event());
                } else if (item.delaySeconds() > 0) {
                    enqueueDelayed(item.event(), Duration.ofSeconds(item.delaySeconds()));
                } else {
                    enqueue(item.event());
                }
                succeeded.add(item.batchId());
            } catch (RuntimeException ex) {
                failed.put(item.batchId(), ex);
            }
        }
        return new BatchEnqueueResult(succeeded, failed);
    }

    record VisibilityChange(String receiptHandle, int delaySeconds) {
    }

    List<QueueMessage> poll(int maxMessages);

    default List<QueueMessage> poll(int maxMessages, int firstPageWaitSeconds) {
        return poll(maxMessages);
    }

    void acknowledge(String receiptHandle);

    default void acknowledgeBatch(List<String> receiptHandles) {
        for (String handle : receiptHandles) {
            acknowledge(handle);
        }
    }

    default boolean supportsVisibilityReschedule() {
        return false;
    }

    default boolean rescheduleVisibility(String receiptHandle, int delaySeconds) {
        return false;
    }

    default List<String> rescheduleVisibilityBatch(List<VisibilityChange> changes) {
        if (changes == null || changes.isEmpty()) {
            return List.of();
        }
        List<String> succeeded = new ArrayList<>(changes.size());
        for (VisibilityChange change : changes) {
            if (change != null && rescheduleVisibility(change.receiptHandle(), change.delaySeconds())) {
                succeeded.add(change.receiptHandle());
            }
        }
        return succeeded;
    }
}
