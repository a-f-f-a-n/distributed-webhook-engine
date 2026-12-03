package com.webhook.engine.port;

import com.webhook.engine.domain.WebhookEvent;

import java.time.Duration;
import java.util.List;

public interface WebhookQueuePort {

    record QueueMessage(String receiptHandle, WebhookEvent event) {
    }

    void enqueue(WebhookEvent event);

    void enqueueDelayed(WebhookEvent event, Duration delay);

    void enqueueDeadLetter(WebhookEvent event);

    List<QueueMessage> poll(int maxMessages);

    void acknowledge(String receiptHandle);

    default void acknowledgeBatch(List<String> receiptHandles) {
        for (String handle : receiptHandles) {
            acknowledge(handle);
        }
    }
}
