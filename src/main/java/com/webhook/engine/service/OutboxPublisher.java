package com.webhook.engine.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.IdempotencyStorePort;
import com.webhook.engine.port.OutboxPort;
import com.webhook.engine.port.OutboxPort.Destination;
import com.webhook.engine.port.OutboxPort.OutboxEntry;
import com.webhook.engine.port.WebhookQueuePort;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import software.amazon.awssdk.services.sqs.model.SqsException;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Bounded, retryable outbox publisher that forwards durable outbox records to SQS/queue
 * and marks them SENT only after queue acceptance.
 */
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);
    private static final Duration LEASE_DURATION = Duration.ofSeconds(30);
    private static final Duration SENT_OUTBOX_RETENTION = Duration.ofHours(24);
    private static final int DEFAULT_MAX_OUTBOX_ATTEMPTS = 10;
    private static final int PROD_MAX_OUTBOX_ATTEMPTS = 120;
    private static final Set<String> NON_RETRYABLE_SQS_ERROR_CODES = Set.of(
            "InvalidMessageContents",
            "AWS.SimpleQueueService.InvalidMessageContents",
            "MessageTooLong",
            "AWS.SimpleQueueService.MessageTooLong",
            "InvalidParameterValue",
            "InvalidAttributeValue",
            "InvalidAttributeName"
    );
    static final int BATCH_SIZE = 50;
    private static final int MAX_BATCHES_PER_TICK = 10;
    private static final ObjectMapper DEFAULT_MAPPER = new ObjectMapper().registerModule(new JavaTimeModule());

    private final OutboxPort outbox;
    private final WebhookQueuePort queue;
    private final IdempotencyStorePort idempotencyStore;
    private final ObjectMapper objectMapper;
    private final int maxAttempts;
    private final Clock clock;

    public OutboxPublisher(OutboxPort outbox, WebhookQueuePort queue, Clock clock) {
        this(outbox, queue, null, new SimpleMeterRegistry(), DEFAULT_MAPPER, DEFAULT_MAX_OUTBOX_ATTEMPTS, clock);
    }

    public OutboxPublisher(
            OutboxPort outbox,
            WebhookQueuePort queue,
            IdempotencyStorePort idempotencyStore,
            MeterRegistry meterRegistry,
            Clock clock) {
        this(outbox, queue, idempotencyStore, meterRegistry, DEFAULT_MAPPER, PROD_MAX_OUTBOX_ATTEMPTS, clock);
    }

    public OutboxPublisher(
            OutboxPort outbox,
            WebhookQueuePort queue,
            IdempotencyStorePort idempotencyStore,
            MeterRegistry meterRegistry,
            ObjectMapper objectMapper,
            int maxAttempts,
            Clock clock) {
        this.outbox = Objects.requireNonNull(outbox);
        this.queue = Objects.requireNonNull(queue);
        this.idempotencyStore = idempotencyStore;
        this.objectMapper = Objects.requireNonNull(objectMapper);
        if (maxAttempts <= 0) {
            throw new IllegalArgumentException("maxAttempts must be > 0");
        }
        this.maxAttempts = maxAttempts;
        this.clock = Objects.requireNonNull(clock);
        Objects.requireNonNull(meterRegistry);
        Gauge.builder("webhook.outbox.pending", outbox, o -> o.countByStatus("PENDING"))
                .register(meterRegistry);
        Gauge.builder("webhook.outbox.failed", outbox, o -> o.countByStatus("FAILED"))
                .register(meterRegistry);
    }

    @Scheduled(fixedDelayString = "${webhook.outbox.poll-interval-ms:100}")
    public int publishPendingBatch() {
        int totalPublished = 0;
        for (int round = 0; round < MAX_BATCHES_PER_TICK; round++) {
            List<OutboxEntry> entries = outbox.claimBatch(BATCH_SIZE, LEASE_DURATION);
            if (entries.isEmpty()) {
                break;
            }
            List<WebhookQueuePort.BatchEnqueueItem> validItems = new ArrayList<>(entries.size());
            Map<String, OutboxEntry> entriesByBatchId = new LinkedHashMap<>(entries.size());
            for (OutboxEntry entry : entries) {
                try {
                    WebhookEvent event = entry.event();
                    if (event == null) {
                        event = objectMapper.readValue(entry.rawPayloadJson(), WebhookEvent.class);
                    }
                    String batchId = Long.toString(entry.id());
                    validItems.add(new WebhookQueuePort.BatchEnqueueItem(
                            batchId, event, entry.rawPayloadJson(), entry.destination(), entry.delaySeconds(), entry.tenantId()));
                    entriesByBatchId.put(batchId, entry);
                } catch (JsonProcessingException | IllegalArgumentException ex) {
                    if (outbox.markDead(entry.id(), entry.leaseToken())) {
                        log.error("Poison outbox entry {} (eventId={}); marked FAILED immediately",
                                entry.id(), entry.eventId(), ex);
                    }
                }
            }
            if (!validItems.isEmpty()) {
                WebhookQueuePort.BatchEnqueueResult result = queue.enqueueBatch(validItems);
                Map<String, List<Long>> succeededByToken = new LinkedHashMap<>();
                for (String batchId : result.succeededIds()) {
                    OutboxEntry entry = entriesByBatchId.get(batchId);
                    if (entry != null) {
                        succeededByToken
                                .computeIfAbsent(entry.leaseToken(), k -> new ArrayList<>())
                                .add(entry.id());
                    }
                }
                for (Map.Entry<String, List<Long>> group : succeededByToken.entrySet()) {
                    totalPublished += outbox.markSentBatch(group.getValue(), group.getKey());
                }
                for (Map.Entry<String, RuntimeException> failure : result.failedErrors().entrySet()) {
                    OutboxEntry entry = entriesByBatchId.get(failure.getKey());
                    if (entry == null) {
                        continue;
                    }
                    RuntimeException ex = failure.getValue();
                    boolean nonRetryableSqs = isNonRetryableSqsError(ex);
                    if (nonRetryableSqs || entry.attempts() + 1 >= maxAttempts) {
                        if (outbox.markDead(entry.id(), entry.leaseToken())) {
                            log.error("Outbox entry {} (eventId={}) marked FAILED (nonRetryable={}, attempts={})",
                                    entry.id(), entry.eventId(), nonRetryableSqs, entry.attempts() + 1, ex);
                        }
                    } else {
                        long backoffSeconds = Math.min(60, 1L << Math.min(entry.attempts(), 6));
                        if (outbox.markFailed(entry.id(), entry.leaseToken(), clock.instant().plusSeconds(backoffSeconds))) {
                            log.warn("Failed to publish outbox entry {} (eventId={}); rescheduled in {}s",
                                    entry.id(), entry.eventId(), backoffSeconds, ex);
                        }
                    }
                }
            }
            if (entries.size() < BATCH_SIZE) {
                break;
            }
        }
        return totalPublished;
    }

    static boolean isNonRetryableSqsError(RuntimeException ex) {
        if (!(ex instanceof SqsException sqsEx)) {
            return false;
        }
        if (sqsEx.isThrottlingException() || sqsEx.isClockSkewException() || sqsEx.isRetryableException()) {
            return false;
        }
        String errorCode = sqsEx.awsErrorDetails() != null ? sqsEx.awsErrorDetails().errorCode() : null;
        return errorCode != null && NON_RETRYABLE_SQS_ERROR_CODES.contains(errorCode);
    }

    @Scheduled(fixedDelayString = "${webhook.outbox.cleanup-interval-ms:3600000}")
    public void purgeStaleRecords() {
        int purgedOutbox = outbox.purgeSentOlderThan(clock.instant().minus(SENT_OUTBOX_RETENTION));
        int purgedIdempotency = idempotencyStore != null ? idempotencyStore.purgeExpired() : 0;
        if (purgedOutbox > 0 || purgedIdempotency > 0) {
            log.info("Purged {} sent outbox rows and {} expired idempotency rows", purgedOutbox, purgedIdempotency);
        }
    }

    static void dispatchToQueue(WebhookQueuePort queue, Destination destination, int delaySeconds, WebhookEvent event) {
        if (destination == Destination.DLQ) {
            queue.enqueueDeadLetter(event);
        } else if (delaySeconds > 0) {
            queue.enqueueDelayed(event, Duration.ofSeconds(delaySeconds));
        } else {
            queue.enqueue(event);
        }
    }
}
