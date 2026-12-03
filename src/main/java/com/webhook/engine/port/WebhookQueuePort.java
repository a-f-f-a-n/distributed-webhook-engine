package com.webhook.engine.port;

import com.webhook.engine.domain.WebhookEvent;

import java.time.Duration;
import java.util.List;

public interface WebhookQueuePort {

    void enqueue(WebhookEvent event);

    void enqueueDelayed(WebhookEvent event, Duration delay);

    void enqueueDeadLetter(WebhookEvent event);

    List<WebhookEvent> poll(int maxMessages);
}
