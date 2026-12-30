package com.webhook.engine.service;

import com.webhook.engine.adapter.memory.InMemoryOutboxAdapter;
import com.webhook.engine.adapter.memory.InMemoryWebhookQueueAdapter;
import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.OutboxPort.Destination;
import com.webhook.engine.port.WebhookQueuePort;
import com.webhook.engine.support.MutableClock;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;

class OutboxPublisherTest {

    @Test
    void retainsPendingOutboxEntryOnQueueOutageAndRecoversWhenQueueRestored() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-03T12:00:00Z"));
        InMemoryOutboxAdapter outbox = new InMemoryOutboxAdapter(clock);
        InMemoryWebhookQueueAdapter delegateQueue = new InMemoryWebhookQueueAdapter(clock);
        AtomicBoolean outage = new AtomicBoolean(true);

        WebhookQueuePort flakyQueue = new WebhookQueuePort() {
            @Override public void enqueue(WebhookEvent event) {
                if (outage.get()) throw new RuntimeException("SQS unavailable");
                delegateQueue.enqueue(event);
            }
            @Override public void enqueueDelayed(WebhookEvent event, Duration delay) { delegateQueue.enqueueDelayed(event, delay); }
            @Override public void enqueueDeadLetter(WebhookEvent event) { delegateQueue.enqueueDeadLetter(event); }
            @Override public List<QueueMessage> poll(int maxMessages) { return delegateQueue.poll(maxMessages); }
            @Override public void acknowledge(String receiptHandle) { delegateQueue.acknowledge(receiptHandle); }
        };

        OutboxPublisher publisher = new OutboxPublisher(outbox, flakyQueue, clock);
        WebhookEvent event = new WebhookEvent(
                "evt-outbox-1", "ep-1", "order.created", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null
        );
        outbox.append(Destination.MAIN, 0, event);

        // First publish fails during SQS outage -> remains pending
        assertEquals(0, publisher.publishPendingBatch());
        assertEquals(1, outbox.pendingCount());

        // Restore SQS and advance past 1s backoff -> published & marked SENT
        outage.set(false);
        clock.advance(Duration.ofSeconds(2));
        assertEquals(1, publisher.publishPendingBatch());
        assertEquals(0, outbox.pendingCount());
        assertEquals(1, delegateQueue.poll(10).size());
    }

    @Test
    void marksOutboxEntryDeadAfterMaxAttempts() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-03T12:00:00Z"));
        var repository = new com.webhook.engine.adapter.memory.InMemoryWebhookRepositoryAdapter();
        repository.saveEndpoint(new com.webhook.engine.domain.WebhookEndpoint(
                "ep-1", "tenant-1", "https://example.com/hook", "secret", true, 10, 20, clock.instant()));
        InMemoryOutboxAdapter outbox = new InMemoryOutboxAdapter(clock, repository);
        WebhookQueuePort brokenQueue = new WebhookQueuePort() {
            @Override public void enqueue(WebhookEvent event) { throw new RuntimeException("permanent error"); }
            @Override public void enqueueDelayed(WebhookEvent event, Duration delay) {}
            @Override public void enqueueDeadLetter(WebhookEvent event) {}
            @Override public List<QueueMessage> poll(int maxMessages) { return List.of(); }
            @Override public void acknowledge(String receiptHandle) {}
        };

        OutboxPublisher publisher = new OutboxPublisher(outbox, brokenQueue, clock);
        outbox.append(Destination.MAIN, 0, new WebhookEvent(
                "evt-dead-outbox", "ep-1", "ping", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null
        ));

        for (int i = 0; i < 10; i++) {
            publisher.publishPendingBatch();
            clock.advance(Duration.ofSeconds(120));
        }
        assertEquals(0, outbox.pendingCount());
        assertEquals(1L, outbox.countByStatus("FAILED"));
        assertEquals(1, outbox.replayFailedOutbox("tenant-1"));
        assertEquals(0L, outbox.countByStatus("FAILED"));
        assertEquals(1L, outbox.countByStatus("PENDING"));
    }

    @Test
    void rejectsStaleOutboxLeaseTokenAfterLeaseExpiryAndReclaim() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-03T12:00:00Z"));
        InMemoryOutboxAdapter outbox = new InMemoryOutboxAdapter(clock);
        outbox.append(Destination.MAIN, 0, new WebhookEvent(
                "evt-lease-fence", "ep-1", "ping", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null
        ));

        var worker1 = outbox.claimBatch(10, Duration.ofSeconds(30)).getFirst();
        clock.advance(Duration.ofSeconds(31));
        var worker2 = outbox.claimBatch(10, Duration.ofSeconds(30)).getFirst();

        org.junit.jupiter.api.Assertions.assertFalse(outbox.markSent(worker1.id(), worker1.leaseToken()));
        org.junit.jupiter.api.Assertions.assertFalse(outbox.markFailed(worker1.id(), worker1.leaseToken(), clock.instant().plusSeconds(5)));
        org.junit.jupiter.api.Assertions.assertFalse(outbox.markDead(worker1.id(), worker1.leaseToken()));
        org.junit.jupiter.api.Assertions.assertTrue(outbox.markSent(worker2.id(), worker2.leaseToken()));
    }

    @Test
    void isolatesPoisonOutboxRowAndPublishesValidRowsInSameBatch() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-03T12:00:00Z"));
        InMemoryWebhookQueueAdapter queue = new InMemoryWebhookQueueAdapter(clock);
        java.util.concurrent.atomic.AtomicBoolean poisonDead = new java.util.concurrent.atomic.AtomicBoolean(false);
        InMemoryOutboxAdapter poisonPlusValidOutbox = new InMemoryOutboxAdapter(
                clock, new com.webhook.engine.adapter.memory.InMemoryWebhookRepositoryAdapter()) {
            @Override public List<OutboxEntry> claimBatch(int limit, Duration lease) {
                return List.of(
                        new OutboxEntry(1L, "evt-poison", Destination.MAIN, 0, null, "{corrupt-json", 0, "tok-1"),
                        new OutboxEntry(2L, "evt-valid", Destination.MAIN, 0, new WebhookEvent(
                                "evt-valid", "ep-1", "ping", "{}", Map.of(), 0,
                                DeliveryStatus.PENDING, clock.instant(), null, null), null, 0, "tok-2")
                );
            }
            @Override public boolean markSent(long outboxId, String leaseToken) { return outboxId == 2L; }
            @Override public boolean markDead(long outboxId, String leaseToken) {
                if (outboxId == 1L) poisonDead.set(true);
                return true;
            }
        };

        OutboxPublisher publisher = new OutboxPublisher(poisonPlusValidOutbox, queue, clock);
        assertEquals(1, publisher.publishPendingBatch());
        org.junit.jupiter.api.Assertions.assertTrue(poisonDead.get());
        assertEquals(1, queue.poll(10).size());
    }

    @Test
    void drainsMultipleBatchesInSingleTick() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-03T12:00:00Z"));
        InMemoryOutboxAdapter outbox = new InMemoryOutboxAdapter(clock);
        InMemoryWebhookQueueAdapter queue = new InMemoryWebhookQueueAdapter(clock);
        for (int i = 0; i < 60; i++) {
            outbox.append(Destination.MAIN, 0, new WebhookEvent(
                    "evt-batch-" + i, "ep-1", "ping", "{}", Map.of(), 0,
                    DeliveryStatus.PENDING, clock.instant(), null, null
            ));
        }

        OutboxPublisher publisher = new OutboxPublisher(outbox, queue, clock);
        assertEquals(60, publisher.publishPendingBatch());
        assertEquals(0, outbox.pendingCount());
        assertEquals(60, queue.poll(100).size());
    }

    @Test
    void retriesTransientSqs4xxErrorsAndDeadLettersPermanentPayloadErrors() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-03T12:00:00Z"));
        InMemoryOutboxAdapter transientOutbox = new InMemoryOutboxAdapter(clock);
        InMemoryWebhookQueueAdapter delegateQueue = new InMemoryWebhookQueueAdapter(clock);
        AtomicBoolean failTransient = new AtomicBoolean(true);

        WebhookQueuePort transientErrorQueue = new WebhookQueuePort() {
            @Override public void enqueue(WebhookEvent event) { delegateQueue.enqueue(event); }
            @Override public void enqueueDelayed(WebhookEvent event, Duration delay) { delegateQueue.enqueueDelayed(event, delay); }
            @Override public void enqueueDeadLetter(WebhookEvent event) { delegateQueue.enqueueDeadLetter(event); }
            @Override public List<QueueMessage> poll(int maxMessages) { return delegateQueue.poll(maxMessages); }
            @Override public void acknowledge(String receiptHandle) { delegateQueue.acknowledge(receiptHandle); }
            @Override public BatchEnqueueResult enqueueBatch(List<BatchEnqueueItem> items) {
                if (!failTransient.get()) {
                    return WebhookQueuePort.super.enqueueBatch(items);
                }
                Map<String, RuntimeException> failed = new java.util.LinkedHashMap<>();
                for (BatchEnqueueItem item : items) {
                    boolean kms = item.event().eventId().equals("evt-kms");
                    failed.put(item.batchId(), (software.amazon.awssdk.services.sqs.model.SqsException)
                            software.amazon.awssdk.services.sqs.model.SqsException.builder()
                                    .statusCode(kms ? 400 : 403)
                                    .message(kms ? "KMS throttled" : "Request throttled")
                                    .awsErrorDetails(software.amazon.awssdk.awscore.exception.AwsErrorDetails.builder()
                                            .errorCode(kms ? "KmsThrottled" : "RequestThrottled")
                                            .errorMessage(kms ? "KMS throttled" : "Request throttled")
                                            .serviceName("SQS")
                                            .build())
                                    .build());
                }
                return new BatchEnqueueResult(List.of(), failed);
            }
        };

        transientOutbox.append(Destination.MAIN, 0, new WebhookEvent(
                "evt-kms", "ep-1", "ping", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null));
        transientOutbox.append(Destination.MAIN, 0, new WebhookEvent(
                "evt-throttled", "ep-1", "ping", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null));

        OutboxPublisher transientPublisher = new OutboxPublisher(transientOutbox, transientErrorQueue, clock);
        assertEquals(0, transientPublisher.publishPendingBatch());
        assertEquals(0L, transientOutbox.countByStatus("FAILED"));
        assertEquals(2, transientOutbox.pendingCount());

        failTransient.set(false);
        clock.advance(Duration.ofSeconds(2));
        assertEquals(2, transientPublisher.publishPendingBatch());
        assertEquals(0, transientOutbox.pendingCount());
        assertEquals(2, delegateQueue.poll(10).size());

        InMemoryOutboxAdapter permanentOutbox = new InMemoryOutboxAdapter(clock);
        WebhookQueuePort permanentErrorQueue = new WebhookQueuePort() {
            @Override public void enqueue(WebhookEvent event) {}
            @Override public void enqueueDelayed(WebhookEvent event, Duration delay) {}
            @Override public void enqueueDeadLetter(WebhookEvent event) {}
            @Override public List<QueueMessage> poll(int maxMessages) { return List.of(); }
            @Override public void acknowledge(String receiptHandle) {}
            @Override public BatchEnqueueResult enqueueBatch(List<BatchEnqueueItem> items) {
                Map<String, RuntimeException> failed = new java.util.LinkedHashMap<>();
                for (BatchEnqueueItem item : items) {
                    String code = item.event().eventId().equals("evt-invalid")
                            ? "InvalidMessageContents" : "MessageTooLong";
                    failed.put(item.batchId(), (software.amazon.awssdk.services.sqs.model.SqsException)
                            software.amazon.awssdk.services.sqs.model.SqsException.builder()
                                    .statusCode(400)
                                    .message(code)
                                    .awsErrorDetails(software.amazon.awssdk.awscore.exception.AwsErrorDetails.builder()
                                            .errorCode(code)
                                            .errorMessage(code)
                                            .serviceName("SQS")
                                            .build())
                                    .build());
                }
                return new BatchEnqueueResult(List.of(), failed);
            }
        };

        permanentOutbox.append(Destination.MAIN, 0, new WebhookEvent(
                "evt-invalid", "ep-1", "ping", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null));
        permanentOutbox.append(Destination.MAIN, 0, new WebhookEvent(
                "evt-too-long", "ep-1", "ping", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null));

        OutboxPublisher permanentPublisher = new OutboxPublisher(permanentOutbox, permanentErrorQueue, clock);
        assertEquals(0, permanentPublisher.publishPendingBatch());
        assertEquals(2L, permanentOutbox.countByStatus("FAILED"));
        assertEquals(0, permanentOutbox.pendingCount());
    }
}
