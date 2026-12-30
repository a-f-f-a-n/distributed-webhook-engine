package com.webhook.engine.service;

import com.webhook.engine.adapter.memory.InMemoryWebhookQueueAdapter;
import com.webhook.engine.adapter.memory.InMemoryWebhookRepositoryAdapter;
import com.webhook.engine.domain.DeliveryResult;
import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEndpoint;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.WebhookHttpClientPort;
import com.webhook.engine.port.WebhookHttpClientPort.HttpResponse;
import com.webhook.engine.resilience.CircuitBreaker;
import com.webhook.engine.resilience.ExponentialBackoffJitter;
import com.webhook.engine.resilience.TokenBucketRateLimiter;
import com.webhook.engine.security.HmacSigner;
import com.webhook.engine.support.MutableClock;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WebhookDeliveryEngineTest {

    private MutableClock clock;
    private InMemoryWebhookRepositoryAdapter repository;
    private InMemoryWebhookQueueAdapter queue;
    private HmacSigner signer;
    private TokenBucketRateLimiter rateLimiter;
    private CircuitBreaker circuitBreaker;
    private ExponentialBackoffJitter backoff;
    private WebhookEndpoint endpoint;

    @BeforeEach
    void setUp() {
        clock = new MutableClock(Instant.parse("2026-12-02T12:00:00Z"));
        repository = new InMemoryWebhookRepositoryAdapter();
        queue = new InMemoryWebhookQueueAdapter();
        signer = new HmacSigner();
        rateLimiter = new TokenBucketRateLimiter(clock);
        circuitBreaker = new CircuitBreaker(2, Duration.ofSeconds(30), 1, clock);
        backoff = new ExponentialBackoffJitter(Duration.ofMillis(100), Duration.ofSeconds(10), 2.0, new Random(1L));

        endpoint = new WebhookEndpoint(
                "ep-1", "tenant-1", "https://hooks.example.com/events",
                "whsec_test_secret", true, 5, 2, clock.instant()
        );
        repository.saveEndpoint(endpoint);
    }

    private WebhookDeliveryEngine.Builder engineBuilder(
            com.webhook.engine.port.WebhookRepositoryPort repo,
            com.webhook.engine.port.WebhookQueuePort q,
            WebhookHttpClientPort client) {
        return WebhookDeliveryEngine.builder(repo, q, client)
                .hmacSigner(signer)
                .rateLimiter(rateLimiter)
                .circuitBreaker(circuitBreaker)
                .backoff(backoff)
                .clock(clock);
    }

    @Test
    void deliversWithValidHmacSignatureOn2xx() {
        AtomicReference<Map<String, String>> capturedHeaders = new AtomicReference<>();
        WebhookHttpClientPort httpClient = (url, body, headers) -> {
            capturedHeaders.set(headers);
            return new HttpResponse(200, "ok", null);
        };

        WebhookDeliveryEngine engine = engineBuilder(repository, queue, httpClient).maxAttempts(3).build();

        WebhookEvent event = new WebhookEvent(
                "evt-1", "ep-1", "invoice.paid", "{\"total\":42}",
                Map.of(), 0, DeliveryStatus.PENDING, clock.instant(), null, null
        );
        repository.saveEvent(event);

        DeliveryResult result = engine.deliver(event);

        assertTrue(result.delivered());
        assertEquals(DeliveryStatus.DELIVERED, result.resultingStatus());
        assertNotNull(capturedHeaders.get());
        String sig = capturedHeaders.get().get(WebhookDeliveryEngine.HEADER_SIGNATURE);
        assertTrue(signer.verify("whsec_test_secret", sig, "{\"total\":42}", clock.instant(), Duration.ofMinutes(5)));
        assertEquals(DeliveryStatus.DELIVERED, repository.findEventById("evt-1").orElseThrow().status());
        assertEquals(1, repository.findAttemptsByEventId("evt-1").size());
    }

    @Test
    void schedulesRetryAndEventuallyDeadLettersAfterMaxAttempts() {
        WebhookHttpClientPort failingClient = (url, body, headers) -> new HttpResponse(503, "unavailable", null);
        WebhookDeliveryEngine engine = engineBuilder(repository, queue, failingClient).maxAttempts(2).build();

        WebhookEvent event = new WebhookEvent(
                "evt-2", "ep-1", "invoice.failed", "{}",
                Map.of(), 0, DeliveryStatus.PENDING, clock.instant(), null, null
        );
        repository.saveEvent(event);

        // Attempt 1 -> RETRY_SCHEDULED
        DeliveryResult first = engine.deliver(event);
        assertFalse(first.delivered());
        assertEquals(DeliveryStatus.RETRY_SCHEDULED, first.resultingStatus());

        WebhookEvent afterFirst = repository.findEventById("evt-2").orElseThrow();
        assertEquals(1, afterFirst.attemptCount());

        // Attempt 2 -> DEAD_LETTER (maxAttempts = 2)
        clock.advance(Duration.ofSeconds(1));
        DeliveryResult second = engine.deliver(afterFirst);
        assertFalse(second.delivered());
        assertEquals(DeliveryStatus.DEAD_LETTER, second.resultingStatus());
        assertEquals(1, queue.deadLetters().size());
    }

    @Test
    void reschedulesWhenRateLimitExceeded() {
        WebhookHttpClientPort okClient = (url, body, headers) -> new HttpResponse(200, "ok", null);
        WebhookDeliveryEngine engine = engineBuilder(repository, queue, okClient).maxAttempts(3).build();

        // Burst capacity is 2; consume both tokens
        for (int i = 1; i <= 2; i++) {
            WebhookEvent e = new WebhookEvent(
                    "evt-ok-" + i, "ep-1", "ping", "{}",
                    Map.of(), 0, DeliveryStatus.PENDING, clock.instant(), null, null
            );
            repository.saveEvent(e);
            assertTrue(engine.deliver(e).delivered());
        }

        // 3rd immediate event is rate-limited (429) and rescheduled
        WebhookEvent limited = new WebhookEvent(
                "evt-limited", "ep-1", "ping", "{}",
                Map.of(), 0, DeliveryStatus.PENDING, clock.instant(), null, null
        );
        repository.saveEvent(limited);
        DeliveryResult result = engine.deliver(limited);
        assertEquals(DeliveryStatus.RETRY_SCHEDULED, result.resultingStatus());
        assertEquals(429, result.statusCode());
    }

    @Test
    void shortCircuitsWhenCircuitBreakerIsOpen() {
        WebhookHttpClientPort failingClient = (url, body, headers) -> new HttpResponse(500, "err", null);
        WebhookDeliveryEngine engine = engineBuilder(repository, queue, failingClient).maxAttempts(5).build();

        // 2 failures trip circuit breaker (threshold = 2)
        for (int i = 1; i <= 2; i++) {
            WebhookEvent e = new WebhookEvent(
                    "evt-fail-" + i, "ep-1", "ping", "{}",
                    Map.of(), 0, DeliveryStatus.PENDING, clock.instant(), null, null
            );
            repository.saveEvent(e);
            engine.deliver(e);
        }
        assertEquals(CircuitBreaker.State.OPEN, circuitBreaker.getState("ep-1"));

        // Next delivery is short-circuited without invoking HTTP client
        WebhookEvent blocked = new WebhookEvent(
                "evt-blocked", "ep-1", "ping", "{}",
                Map.of(), 0, DeliveryStatus.PENDING, clock.instant(), null, null
        );
        repository.saveEvent(blocked);
        DeliveryResult result = engine.deliver(blocked);
        assertEquals(DeliveryStatus.RETRY_SCHEDULED, result.resultingStatus());
        assertEquals(0, result.statusCode());
        assertTrue(result.errorMessage().contains("Circuit breaker OPEN"));
    }

    @Test
    void pollAndDeliverSchedulesFairlyAcrossTenants() throws Exception {
        repository.saveEndpoint(new WebhookEndpoint(
                "ep-1-fair", "tenant-1", "https://hooks.tenant1.com/events",
                "whsec_1", true, 50, 50, clock.instant()
        ));
        repository.saveEndpoint(new WebhookEndpoint(
                "ep-2", "tenant-2", "https://hooks.tenant2.com/events",
                "whsec_2", true, 50, 50, clock.instant()
        ));

        java.util.List<String> scheduledOrder = new java.util.ArrayList<>();
        var recordingScheduler = new com.webhook.engine.resilience.DeficitRoundRobinScheduler<com.webhook.engine.port.WebhookQueuePort.QueueMessage>() {
            @Override
            public synchronized java.util.List<com.webhook.engine.port.WebhookQueuePort.QueueMessage> pollBatch(int maxItems) {
                var batch = super.pollBatch(maxItems);
                batch.forEach(m -> scheduledOrder.add(m.event().eventId()));
                return batch;
            }
        };

        java.util.concurrent.CountDownLatch latch = new java.util.concurrent.CountDownLatch(14);
        WebhookDeliveryEngine engine = engineBuilder(repository, queue, (url, body, headers) -> {
            latch.countDown();
            return new HttpResponse(200, "ok", null);
        }).scheduler(recordingScheduler).maxAttempts(3).build();

        // Tenant 1 floods 12 events before Tenant 2 submits 2 events
        for (int i = 1; i <= 12; i++) {
            engine.submit(new WebhookEvent(
                    "t1-" + i, "ep-1-fair", "ping", "{}",
                    Map.of(), 0, DeliveryStatus.PENDING, clock.instant(), null, null
            ));
        }
        engine.submit(new WebhookEvent(
                "t2-1", "ep-2", "ping", "{}",
                Map.of(), 0, DeliveryStatus.PENDING, clock.instant(), null, null
        ));
        engine.submit(new WebhookEvent(
                "t2-2", "ep-2", "ping", "{}",
                Map.of(), 0, DeliveryStatus.PENDING, clock.instant(), null, null
        ));

        engine.pollAndDeliver();
        assertTrue(latch.await(5, java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(14, scheduledOrder.size());
        assertEquals("t2-1", scheduledOrder.get(1));
        assertEquals("t2-2", scheduledOrder.get(3));
        engine.close();
    }

    @Test
    void rejectsDuplicateIdempotencyKeyAndReplaysDeadLetters() {
        io.micrometer.core.instrument.simple.SimpleMeterRegistry registry =
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        WebhookHttpClientPort failingThenOk = new WebhookHttpClientPort() {
            int calls = 0;
            @Override
            public HttpResponse post(String url, String body, Map<String, String> headers) {
                calls++;
                return calls == 1 ? new HttpResponse(500, "err", null) : new HttpResponse(200, "ok", null);
            }
        };

        WebhookDeliveryEngine engine = engineBuilder(repository, queue, failingThenOk)
                .meterRegistry(registry)
                .maxAttempts(1)
                .build();

        WebhookEvent event = new WebhookEvent(
                "evt-idem", "ep-1", "order.paid", "{\"amount\":10}",
                Map.of(), 0, DeliveryStatus.PENDING, clock.instant(), null, null
        );
        engine.submit(event, "idem-key-1");

        // Same key + different payload -> DuplicateEventException
        WebhookEvent conflicting = new WebhookEvent(
                "evt-idem-conflict", "ep-1", "order.paid", "{\"amount\":999}",
                Map.of(), 0, DeliveryStatus.PENDING, clock.instant(), null, null
        );
        org.junit.jupiter.api.Assertions.assertThrows(
                DuplicateEventException.class,
                () -> engine.submit(conflicting, "idem-key-1")
        );

        // First delivery fails with maxAttempts=1 -> DEAD_LETTER
        assertEquals(DeliveryStatus.DEAD_LETTER, engine.deliver(event).resultingStatus());
        assertEquals(1.0, registry.counter("webhook.delivery.dlq").count());

        // Stale duplicate message cannot regress terminal DEAD_LETTER state
        assertEquals(DeliveryStatus.DEAD_LETTER, engine.deliver(event).resultingStatus());

        // Replay DLQ -> increments replayGeneration, preserves attempt history, second delivery succeeds
        int replayed = engine.replayDeadLettersForTenant("tenant-1", "ep-1");
        assertEquals(1, replayed);

        WebhookEvent reset = repository.findEventById("evt-idem").orElseThrow();
        assertEquals(DeliveryStatus.PENDING, reset.status());
        assertEquals(1, reset.replayGeneration());
        assertTrue(engine.deliver(reset).delivered());
        assertEquals(1.0, registry.counter("webhook.delivery.success").count());
        assertEquals(2, repository.findAttemptsByEventId("evt-idem").size());
    }

    @Test
    void cachesEndpointLookupsWithinTtl() {
        java.util.concurrent.atomic.AtomicInteger lookups = new java.util.concurrent.atomic.AtomicInteger();
        var countingRepo = new InMemoryWebhookRepositoryAdapter() {
            @Override
            public java.util.Optional<WebhookEndpoint> findEndpointById(String id) {
                lookups.incrementAndGet();
                return super.findEndpointById(id);
            }
        };
        countingRepo.saveEndpoint(endpoint);

        WebhookDeliveryEngine engine = engineBuilder(
                countingRepo, queue, (url, body, headers) -> new HttpResponse(200, "ok", null))
                .maxAttempts(3).build();

        WebhookEvent event = new WebhookEvent(
                "evt-cache", "ep-1", "ping", "{}", Map.of(), 0, DeliveryStatus.PENDING, clock.instant(), null, null
        );
        engine.submit(event);
        assertTrue(engine.deliver(event).delivered());

        // submit + deliver should only hit repository.findEndpointById once!
        assertEquals(1, lookups.get());

        // After 31s TTL expiry, next lookup refreshes from repository
        clock.advance(Duration.ofSeconds(31));
        WebhookEvent event2 = new WebhookEvent(
                "evt-cache-2", "ep-1", "ping", "{}", Map.of(), 0, DeliveryStatus.PENDING, clock.instant(), null, null
        );
        countingRepo.saveEvent(event2);
        assertTrue(engine.deliver(event2).delivered());
        assertEquals(2, lookups.get());
        engine.close();
    }

    @Test
    void permanent4xxSkipsRetriesAndMovesDirectlyToDlq() {
        WebhookHttpClientPort badRequestClient = (url, body, headers) -> new HttpResponse(400, "bad payload", null);
        WebhookDeliveryEngine engine = engineBuilder(repository, queue, badRequestClient).maxAttempts(5).build();

        WebhookEvent event = new WebhookEvent(
                "evt-400", "ep-1", "order.created", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null
        );
        repository.saveEvent(event);

        DeliveryResult result = engine.deliver(event);
        assertFalse(result.delivered());
        assertEquals(DeliveryStatus.DEAD_LETTER, result.resultingStatus());
        assertEquals(1, queue.deadLetters().size());
    }

    @Test
    void leavesMessageUnacknowledgedOnUnexpectedErrorForVisibilityRecovery() {
        InMemoryWebhookQueueAdapter leaseQueue = new InMemoryWebhookQueueAdapter(clock, Duration.ofSeconds(30));
        java.util.concurrent.CountDownLatch attempted = new java.util.concurrent.CountDownLatch(1);
        WebhookHttpClientPort crashingClient = (url, body, headers) -> {
            attempted.countDown();
            throw new RuntimeException("simulated worker crash");
        };
        WebhookDeliveryEngine engine = engineBuilder(repository, leaseQueue, crashingClient).maxAttempts(3).build();

        WebhookEvent event = new WebhookEvent(
                "evt-crash", "ep-1", "ping", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null
        );
        engine.submit(event);
        engine.pollAndDeliver();
        try {
            assertTrue(attempted.await(5, java.util.concurrent.TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }

        // Message was NOT acknowledged because delivery threw -> still in-flight
        assertEquals(1, leaseQueue.inFlightCount());

        // After visibility timeout expires, message is recoverable again
        clock.advance(Duration.ofSeconds(31));
        assertEquals(1, leaseQueue.poll(10).size());
        engine.close();
    }

    @Test
    void preventsConcurrentDuplicateHttpSendAndRejectsStaleVersion() {
        java.util.concurrent.atomic.AtomicInteger httpCalls = new java.util.concurrent.atomic.AtomicInteger();
        WebhookHttpClientPort countingClient = (url, body, headers) -> {
            httpCalls.incrementAndGet();
            return new HttpResponse(200, "ok", null);
        };
        WebhookDeliveryEngine engine = engineBuilder(repository, queue, countingClient).maxAttempts(3).build();

        WebhookEvent v0 = new WebhookEvent(
                "evt-lease", "ep-1", "ping", "{}", Map.of(), 0, 0, 0L,
                DeliveryStatus.PENDING, clock.instant(), null, null
        );
        repository.saveEvent(v0);

        // Pre-claim lease simulates another worker currently executing HTTP POST -> shouldAcknowledge is false
        assertTrue(repository.tryClaimForDelivery(v0, clock.instant(), clock.instant().plusSeconds(30)).isPresent());
        DeliveryResult skipped = engine.deliver(v0);
        assertEquals(0, httpCalls.get());
        assertFalse(skipped.shouldAcknowledge());

        // Advance past lease expiry, update DB to version 2 (simulating progress after claim), send stale v0 -> ignored & acked
        clock.advance(Duration.ofSeconds(31));
        WebhookEvent v2 = v0.withLeaseClaim().withRetry(1, clock.instant(), "http 503");
        repository.saveEvent(v2);
        DeliveryResult staleResult = engine.deliver(v0);
        assertEquals(0, httpCalls.get());
        assertTrue(staleResult.shouldAcknowledge());

        // Delivering current v2 succeeds
        assertTrue(engine.deliver(v2).delivered());
        assertEquals(1, httpCalls.get());
    }

    @Test
    void expiredWorkerWithStaleFencingTokenCannotRecordAttemptOrOverwriteState() {
        WebhookEvent v0 = new WebhookEvent(
                "evt-fence", "ep-1", "ping", "{}", Map.of(), 0, 0, 0L,
                DeliveryStatus.PENDING, clock.instant(), null, null
        );
        repository.saveEvent(v0);

        WebhookDeliveryEngine engine = engineBuilder(repository, queue, (url, body, headers) -> {
                    // Simulate slow HTTP call during which another worker acquires a new claim and delivers
                    WebhookEvent current = repository.findEventById("evt-fence").orElseThrow();
                    repository.saveEvent(current.withLeaseClaim().withDelivered());
                    return new HttpResponse(200, "ok", null);
                }).maxAttempts(3).build();

        DeliveryResult result = engine.deliver(v0);
        assertFalse(result.shouldAcknowledge());
        assertTrue(repository.findAttemptsByEventId("evt-fence").isEmpty());
    }

    @Test
    void deadLettersEventsExceedingMaxAge24HoursAndAllowsFreshWindowOnReplay() {
        WebhookDeliveryEngine engine = engineBuilder(repository, queue, (url, body, headers) -> new HttpResponse(200, "ok", null)).maxAttempts(3).build();

        WebhookEvent oldEvent = new WebhookEvent(
                "evt-old", "ep-1", "ping", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant().minus(Duration.ofHours(25)), null, null
        );
        repository.saveEvent(oldEvent);

        DeliveryResult result = engine.deliver(oldEvent);
        assertEquals(DeliveryStatus.DEAD_LETTER, result.resultingStatus());
        assertTrue(result.errorMessage().contains("Max event age"));

        // Replay gives fresh generationStartedAt window -> delivery succeeds!
        assertEquals(1, engine.replayDeadLettersForTenant("tenant-1", "ep-1"));
        WebhookEvent replayed = repository.findEventById("evt-old").orElseThrow();
        assertTrue(engine.deliver(replayed).delivered());
    }

    @Test
    void capsInFlightDeliveriesPerEndpointSoSlowEndpointDoesNotStarveOthers() throws Exception {
        WebhookEndpoint slowEp = new WebhookEndpoint(
                "ep-slow", "tenant-slow", "https://slow.example.com/hook",
                "whsec_slow", true, 100, 20, clock.instant());
        WebhookEndpoint fastEp = new WebhookEndpoint(
                "ep-fast", "tenant-fast", "https://fast.example.com/hook",
                "whsec_fast", true, 100, 20, clock.instant());
        repository.saveEndpoint(slowEp);
        repository.saveEndpoint(fastEp);

        java.util.concurrent.CountDownLatch entered = new java.util.concurrent.CountDownLatch(8);
        java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        WebhookHttpClientPort client = (url, body, headers) -> {
            if (url.contains("slow.example.com")) {
                entered.countDown();
                try {
                    release.await(5, java.util.concurrent.TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return new HttpResponse(200, null, null);
        };

        WebhookDeliveryEngine engine = engineBuilder(repository, queue, client).maxAttempts(3).build();

        java.util.List<Thread> workers = new java.util.ArrayList<>();
        for (int i = 0; i < 8; i++) {
            WebhookEvent evt = new WebhookEvent(
                    "evt-slow-" + i, "ep-slow", "ping", "{}", Map.of(), 0,
                    DeliveryStatus.PENDING, clock.instant(), null, null);
            repository.saveEvent(evt);
            Thread t = Thread.ofVirtual().start(() -> engine.deliver(evt));
            workers.add(t);
        }

        assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));

        WebhookEvent overflowEvt = new WebhookEvent(
                "evt-slow-overflow", "ep-slow", "ping", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null);
        repository.saveEvent(overflowEvt);
        DeliveryResult deferred = engine.deliver(overflowEvt);
        assertFalse(deferred.delivered());
        assertFalse(deferred.shouldAcknowledge());
        assertEquals("Endpoint concurrency limit reached", deferred.errorMessage());

        WebhookEvent fastEvt = new WebhookEvent(
                "evt-fast", "ep-fast", "ping", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null);
        repository.saveEvent(fastEvt);
        assertTrue(engine.deliver(fastEvt).delivered());

        release.countDown();
        for (Thread t : workers) {
            t.join(5000);
        }
    }

    @Test
    void deadLettersPoisonCryptoErrorWithoutRetrying() {
        com.webhook.engine.security.SecretEncryptor encryptor =
                new com.webhook.engine.security.SecretEncryptor("test-encryption-key-16chars");
        WebhookEndpoint badCryptoEp = new WebhookEndpoint(
                "ep-bad-crypto", "tenant-1", "https://hooks.example.com/bad",
                "enc:v1:not-valid-base64!!!", true, 10, 2, clock.instant());
        repository.saveEndpoint(badCryptoEp);

        WebhookDeliveryEngine engine = engineBuilder(repository, queue, (url, body, headers) -> new HttpResponse(200, null, null)).secretEncryptor(encryptor).maxAttempts(3).maxInFlightDeliveries(32).build();

        WebhookEvent evt = new WebhookEvent(
                "evt-bad-crypto", "ep-bad-crypto", "ping", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null);
        repository.saveEvent(evt);

        DeliveryResult result = engine.deliver(evt);
        assertEquals(DeliveryStatus.DEAD_LETTER, result.resultingStatus());
        assertTrue(result.shouldAcknowledge());
        assertTrue(result.errorMessage().contains("Credential/signing error"));
        assertEquals(DeliveryStatus.DEAD_LETTER, repository.findEventById("evt-bad-crypto").orElseThrow().status());
    }

    @Test
    void reschedulesRateLimitedAndCircuitOpenViaVisibilityWithoutDbWrites() {
        java.util.concurrent.atomic.AtomicInteger visibilityReschedules = new java.util.concurrent.atomic.AtomicInteger();
        InMemoryWebhookQueueAdapter visQueue = new InMemoryWebhookQueueAdapter(clock) {
            @Override
            public boolean rescheduleVisibility(String receiptHandle, int delaySeconds) {
                visibilityReschedules.incrementAndGet();
                return true;
            }
        };
        java.util.concurrent.atomic.AtomicInteger claimCalls = new java.util.concurrent.atomic.AtomicInteger();
        InMemoryWebhookRepositoryAdapter trackingRepo = new InMemoryWebhookRepositoryAdapter() {
            @Override
            public java.util.Optional<WebhookEvent> tryClaimForDelivery(WebhookEvent current, Instant now, Instant leaseUntil) {
                claimCalls.incrementAndGet();
                return super.tryClaimForDelivery(current, now, leaseUntil);
            }
        };
        trackingRepo.saveEndpoint(endpoint); // burst = 2

        WebhookDeliveryEngine engine = engineBuilder(
                trackingRepo, visQueue, (url, body, headers) -> new HttpResponse(200, "ok", null))
                .maxAttempts(3).build();

        // Exhaust burst tokens (2 DB claims)
        for (int i = 1; i <= 2; i++) {
            WebhookEvent e = new WebhookEvent(
                    "evt-vis-ok-" + i, "ep-1", "ping", "{}", Map.of(), 0,
                    DeliveryStatus.PENDING, clock.instant(), null, null);
            trackingRepo.saveEvent(e);
            assertTrue(engine.deliver(e, "rh-ok-" + i).delivered());
        }
        assertEquals(2, claimCalls.get());

        // Rate-limited event with receipt handle -> visibility rescheduled, zero DB claim
        WebhookEvent limited = new WebhookEvent(
                "evt-vis-rl", "ep-1", "ping", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null);
        trackingRepo.saveEvent(limited);
        DeliveryResult rlResult = engine.deliver(limited, "rh-rl");
        assertFalse(rlResult.shouldAcknowledge());
        assertEquals("Rate limit exceeded", rlResult.errorMessage());
        assertEquals(2, claimCalls.get());
        assertEquals(1, visibilityReschedules.get());

        // Trip circuit open -> visibility rescheduled, zero DB claim
        circuitBreaker.recordFailure("ep-1");
        circuitBreaker.recordFailure("ep-1");
        DeliveryResult cbResult = engine.deliver(limited, "rh-cb");
        assertFalse(cbResult.shouldAcknowledge());
        assertTrue(cbResult.errorMessage().contains("Circuit breaker OPEN"));
        assertEquals(2, claimCalls.get());
        assertEquals(2, visibilityReschedules.get());
    }

    @Test
    void pollAndDeliverFlushesAcksViaAcknowledgeBatch() throws Exception {
        java.util.List<Integer> batchSizes = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
        java.util.concurrent.CountDownLatch acked = new java.util.concurrent.CountDownLatch(3);
        InMemoryWebhookQueueAdapter batchAckQueue = new InMemoryWebhookQueueAdapter(clock) {
            @Override
            public void acknowledgeBatch(java.util.List<String> receiptHandles) {
                batchSizes.add(receiptHandles.size());
                super.acknowledgeBatch(receiptHandles);
                receiptHandles.forEach(h -> acked.countDown());
            }
        };
        repository.saveEndpoint(new WebhookEndpoint(
                "ep-batch-ack", "tenant-ack", "https://hooks.ack.example.com",
                "whsec_ack", true, 50, 50, clock.instant()));

        WebhookDeliveryEngine engine = engineBuilder(
                repository, batchAckQueue, (url, body, headers) -> new HttpResponse(200, "ok", null))
                .maxAttempts(3).build();
        for (int i = 0; i < 3; i++) {
            engine.submit(new WebhookEvent(
                    "evt-ack-" + i, "ep-batch-ack", "ping", "{}", Map.of(), 0,
                    DeliveryStatus.PENDING, clock.instant(), null, null));
        }
        engine.pollAndDeliver();
        assertTrue(acked.await(5, java.util.concurrent.TimeUnit.SECONDS));
        assertFalse(batchSizes.isEmpty());
        assertEquals(0, batchAckQueue.inFlightCount());
        engine.close();
    }

    @Test
    void cachesDecryptedSecretKeySpecAcrossDeliveries() {
        java.util.concurrent.atomic.AtomicInteger decryptCalls = new java.util.concurrent.atomic.AtomicInteger();
        com.webhook.engine.security.SecretEncryptor countingEncryptor =
                new com.webhook.engine.security.SecretEncryptor("test-encryption-key-16chars") {
                    @Override
                    public String decrypt(String value) {
                        decryptCalls.incrementAndGet();
                        return super.decrypt(value);
                    }
                };
        String encryptedSecret = countingEncryptor.encrypt("whsec_cached_delivery_secret");
        repository.saveEndpoint(new WebhookEndpoint(
                "ep-cached-key", "tenant-key", "https://hooks.key.example.com",
                encryptedSecret, true, 50, 50, clock.instant()));

        WebhookDeliveryEngine engine = engineBuilder(
                repository, queue, (url, body, headers) -> new HttpResponse(200, "ok", null))
                .secretEncryptor(countingEncryptor).maxAttempts(3).build();

        for (int i = 1; i <= 2; i++) {
            WebhookEvent evt = new WebhookEvent(
                    "evt-cached-key-" + i, "ep-cached-key", "ping", "{}", Map.of(), 0,
                    DeliveryStatus.PENDING, clock.instant(), null, null);
            repository.saveEvent(evt);
            assertTrue(engine.deliver(evt).delivered());
        }
        assertEquals(1, decryptCalls.get());
        engine.close();
    }

    @Test
    void idempotencyFingerprintIncludesCustomHeadersRegardlessOfOrder() {
        WebhookDeliveryEngine engine = engineBuilder(
                repository, queue, (url, body, headers) -> new HttpResponse(200, "ok", null))
                .build();

        Map<String, String> headersAB = new java.util.LinkedHashMap<>();
        headersAB.put("X-A", "1");
        headersAB.put("X-B", "2");
        WebhookEvent original = new WebhookEvent(
                "evt-hdr-orig", "ep-1", "order.paid", "{\"amount\":10}",
                headersAB, 0, DeliveryStatus.PENDING, clock.instant(), null, null
        );
        assertEquals("evt-hdr-orig", engine.submit(original, "idem-hdr-1").eventId());

        Map<String, String> headersBA = new java.util.LinkedHashMap<>();
        headersBA.put("X-B", "2");
        headersBA.put("X-A", "1");
        WebhookEvent reorderedReplay = new WebhookEvent(
                "evt-hdr-replay", "ep-1", "order.paid", "{\"amount\":10}",
                headersBA, 0, DeliveryStatus.PENDING, clock.instant(), null, null
        );
        assertEquals("evt-hdr-orig", engine.submit(reorderedReplay, "idem-hdr-1").eventId());

        WebhookEvent changedHeader = new WebhookEvent(
                "evt-hdr-changed", "ep-1", "order.paid", "{\"amount\":10}",
                Map.of("X-A", "1", "X-B", "999"), 0, DeliveryStatus.PENDING, clock.instant(), null, null
        );
        org.junit.jupiter.api.Assertions.assertThrows(
                DuplicateEventException.class,
                () -> engine.submit(changedHeader, "idem-hdr-1")
        );

        WebhookEvent emptyHeaders = new WebhookEvent(
                "evt-hdr-empty", "ep-1", "order.paid", "{\"amount\":10}",
                Map.of(), 0, DeliveryStatus.PENDING, clock.instant(), null, null
        );
        org.junit.jupiter.api.Assertions.assertThrows(
                DuplicateEventException.class,
                () -> engine.submit(emptyHeaders, "idem-hdr-1")
        );
        engine.close();
    }

    @Test
    void recordsEndToEndDeliveryLatencyFromGenerationStart() {
        io.micrometer.core.instrument.simple.SimpleMeterRegistry registry =
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        WebhookDeliveryEngine engine = engineBuilder(
                repository, queue, (url, body, headers) -> new HttpResponse(200, "ok", null))
                .meterRegistry(registry)
                .build();

        WebhookEvent event = new WebhookEvent(
                "evt-e2e-timer", "ep-1", "order.paid", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null
        );
        repository.saveEvent(event);
        clock.advance(Duration.ofMillis(350));

        assertTrue(engine.deliver(event).delivered());
        var timer = registry.timer("webhook.delivery.e2e.latency");
        assertEquals(1L, timer.count());
        assertTrue(timer.totalTime(java.util.concurrent.TimeUnit.MILLISECONDS) >= 350.0);
        engine.close();
    }

    @Test
    void reschedulesVisibilityOnEndpointConcurrencyDeferralAndPrematureRetry() throws Exception {
        java.util.List<String> rescheduled = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
        com.webhook.engine.port.WebhookQueuePort recordingQueue = new com.webhook.engine.port.WebhookQueuePort() {
            @Override public void enqueue(WebhookEvent event) { queue.enqueue(event); }
            @Override public void enqueueDelayed(WebhookEvent event, Duration delay) { queue.enqueueDelayed(event, delay); }
            @Override public void enqueueDeadLetter(WebhookEvent event) { queue.enqueueDeadLetter(event); }
            @Override public java.util.List<QueueMessage> poll(int maxMessages) { return queue.poll(maxMessages); }
            @Override public void acknowledge(String receiptHandle) { queue.acknowledge(receiptHandle); }
            @Override public boolean rescheduleVisibility(String receiptHandle, int delaySeconds) {
                rescheduled.add(receiptHandle + ":" + delaySeconds);
                return true;
            }
        };

        // Part A: premature retry (nextAttemptAt = now + 7s) reschedules visibility to 7s
        WebhookEvent futureEvent = new WebhookEvent(
                "evt-future-vis", "ep-1", "order.retry", "{}", Map.of(), 1,
                DeliveryStatus.RETRY_SCHEDULED, clock.instant(), clock.instant().plusSeconds(7), "HTTP 503"
        );
        repository.saveEvent(futureEvent);
        WebhookDeliveryEngine prematureEngine = engineBuilder(
                repository, recordingQueue, (url, body, headers) -> new HttpResponse(200, "ok", null))
                .build();
        var prematureRes = prematureEngine.deliver(futureEvent, "rh-future");
        org.junit.jupiter.api.Assertions.assertFalse(prematureRes.shouldAcknowledge());
        assertEquals(java.util.List.of("rh-future:7"), rescheduled);
        prematureEngine.close();

        // Part B: 8 in-flight deliveries fill AdaptiveEndpointController initial slots -> 9th reschedules to 1s
        rescheduled.clear();
        java.util.concurrent.CountDownLatch allStarted = new java.util.concurrent.CountDownLatch(8);
        java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        WebhookDeliveryEngine busyEngine = engineBuilder(
                repository, recordingQueue, (url, body, headers) -> {
                    allStarted.countDown();
                    try {
                        release.await(5, java.util.concurrent.TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    return new HttpResponse(200, "ok", null);
                })
                .rateLimiter((key, cap, rate) -> true)
                .build();

        try (var exec = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 8; i++) {
                WebhookEvent evt = new WebhookEvent(
                        "evt-slot-" + i, "ep-1", "order.paid", "{}", Map.of(), 0,
                        DeliveryStatus.PENDING, clock.instant(), null, null
                );
                repository.saveEvent(evt);
                exec.submit(() -> busyEngine.deliver(evt, "rh-slot"));
            }
            assertTrue(allStarted.await(5, java.util.concurrent.TimeUnit.SECONDS));

            WebhookEvent overflow = new WebhookEvent(
                    "evt-slot-overflow", "ep-1", "order.paid", "{}", Map.of(), 0,
                    DeliveryStatus.PENDING, clock.instant(), null, null
            );
            repository.saveEvent(overflow);
            var deferredRes = busyEngine.deliver(overflow, "rh-overflow");
            org.junit.jupiter.api.Assertions.assertFalse(deferredRes.shouldAcknowledge());
            assertEquals(java.util.List.of("rh-overflow:1"), rescheduled);

            release.countDown();
        }
        busyEngine.close();
    }

    @Test
    void recordsExtendedE2eHistogramBucketsAndDispatchMetrics() {
        io.micrometer.core.instrument.simple.SimpleMeterRegistry registry =
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        WebhookDeliveryEngine engine = engineBuilder(
                repository, queue, (url, body, headers) -> new HttpResponse(200, "ok", null))
                .meterRegistry(registry)
                .build();

        WebhookEvent slowEvt = new WebhookEvent(
                "evt-e2e-bucket", "ep-1", "order.paid", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null
        );
        engine.submit(slowEvt);
        clock.advance(Duration.ofSeconds(120));
        assertTrue(engine.deliver(slowEvt).delivered());

        var snapshot = registry.timer("webhook.delivery.e2e.latency").takeSnapshot();
        assertTrue(java.util.Arrays.stream(snapshot.histogramCounts())
                .anyMatch(c -> c.bucket(java.util.concurrent.TimeUnit.SECONDS) == 120.0 && c.count() >= 1.0));
        assertTrue(java.util.Arrays.stream(snapshot.histogramCounts())
                .anyMatch(c -> c.bucket(java.util.concurrent.TimeUnit.SECONDS) == 600.0));

        engine.pollAndDeliver();
        assertEquals(2.0, registry.counter("webhook.delivery.polls").count());
        assertEquals(1.0, registry.counter("webhook.delivery.polled_messages").count());

        WebhookEvent futureEvt = new WebhookEvent(
                "evt-premature-metric", "ep-1", "order.retry", "{}", Map.of(), 1,
                DeliveryStatus.RETRY_SCHEDULED, clock.instant(), clock.instant().plusSeconds(5), "HTTP 503"
        );
        repository.saveEvent(futureEvt);
        engine.deliver(futureEvt, "rh-m");
        assertEquals(1.0, registry.counter("webhook.delivery.deferred.premature_retry").count());
        assertEquals(1.0, registry.counter("webhook.delivery.visibility_reschedule.calls").count());
        assertEquals(1.0, registry.counter("webhook.delivery.visibility_reschedule.items").count());
        engine.close();
    }

    @Test
    void skipsDatabaseLookupWhenEndpointConcurrencyIsSaturated() throws Exception {
        java.util.concurrent.atomic.AtomicInteger findCalls = new java.util.concurrent.atomic.AtomicInteger();
        InMemoryWebhookRepositoryAdapter countingRepo = new InMemoryWebhookRepositoryAdapter() {
            @Override
            public java.util.Optional<WebhookEvent> findEventById(String eventId) {
                findCalls.incrementAndGet();
                return super.findEventById(eventId);
            }
        };
        countingRepo.saveEndpoint(endpoint);

        java.util.concurrent.CountDownLatch entered = new java.util.concurrent.CountDownLatch(8);
        java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        WebhookDeliveryEngine engine = engineBuilder(countingRepo, queue, (url, body, headers) -> {
            entered.countDown();
            try {
                release.await(5, java.util.concurrent.TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return new HttpResponse(200, "ok", null);
        }).rateLimiter((k, c, r) -> true).build();

        try (var exec = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 8; i++) {
                WebhookEvent evt = new WebhookEvent(
                        "evt-adm-" + i, "ep-1", "ping", "{}", Map.of(), 0,
                        DeliveryStatus.PENDING, clock.instant(), null, null);
                countingRepo.saveEvent(evt);
                exec.submit(() -> engine.deliver(evt));
            }
            assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
            int callsBeforeOverflow = findCalls.get();

            WebhookEvent overflow = new WebhookEvent(
                    "evt-adm-overflow", "ep-1", "ping", "{}", Map.of(), 0,
                    DeliveryStatus.PENDING, clock.instant(), null, null);
            countingRepo.saveEvent(overflow);
            DeliveryResult res = engine.deliver(overflow);
            assertEquals("Endpoint concurrency limit reached", res.errorMessage());
            assertEquals(callsBeforeOverflow, findCalls.get());
            release.countDown();
        }
        engine.close();
    }

    @Test
    void buffersOverflowLocallyBatchesExcessVisibilityAndFlushesOnClose() throws Exception {
        java.util.List<Integer> visibilityBatchSizes = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
        java.util.List<String> visibilityHandles = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
        InMemoryWebhookQueueAdapter batchVisQueue = new InMemoryWebhookQueueAdapter(clock) {
            @Override
            public boolean supportsVisibilityReschedule() {
                return true;
            }

            @Override
            public java.util.List<String> rescheduleVisibilityBatch(java.util.List<VisibilityChange> changes) {
                visibilityBatchSizes.add(changes.size());
                java.util.List<String> ok = new java.util.ArrayList<>();
                for (VisibilityChange c : changes) {
                    visibilityHandles.add(c.receiptHandle());
                    ok.add(c.receiptHandle());
                }
                return ok;
            }
        };

        // 8 active + 16 buffered per endpoint = 24 local; sending 26 forces 2 excess batched reschedules immediately,
        // and close() flushes remaining buffered items.
        java.util.concurrent.CountDownLatch entered = new java.util.concurrent.CountDownLatch(8);
        java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        io.micrometer.core.instrument.simple.SimpleMeterRegistry registry =
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        WebhookDeliveryEngine engine = engineBuilder(repository, batchVisQueue, (url, body, headers) -> {
            entered.countDown();
            try {
                release.await(5, java.util.concurrent.TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return new HttpResponse(200, "ok", null);
        }).rateLimiter((k, c, r) -> true).meterRegistry(registry).maxInFlightDeliveries(32).build();

        for (int i = 0; i < 26; i++) {
            engine.submit(new WebhookEvent(
                    "evt-buf-" + i, "ep-1", "ping", "{}", Map.of(), 0,
                    DeliveryStatus.PENDING, clock.instant(), null, null));
        }

        Thread poller = Thread.ofVirtual().start(engine::pollAndDeliver);
        assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
        Thread.sleep(100);
        // Release active workers before closing so all 24 local events drain via buffer; 2 excess were visibility-rescheduled
        release.countDown();
        poller.join(5000);
        engine.close();

        assertFalse(visibilityBatchSizes.isEmpty());
        assertTrue(visibilityHandles.size() >= 2);
        assertEquals(0.0, registry.get("webhook.delivery.buffer.size").gauge().value(), 1e-6);
    }

    @Test
    void scalesRateLimitVisibilityBackoffProportionallyAndDecaysAfterHorizon() {
        java.util.List<Integer> delays = new java.util.ArrayList<>();
        InMemoryWebhookQueueAdapter trackingQueue = new InMemoryWebhookQueueAdapter(clock) {
            @Override
            public boolean supportsVisibilityReschedule() {
                return true;
            }

            @Override
            public boolean rescheduleVisibility(String receiptHandle, int delaySeconds) {
                delays.add(delaySeconds);
                return true;
            }
        };
        java.util.concurrent.atomic.AtomicBoolean allow = new java.util.concurrent.atomic.AtomicBoolean(false);
        WebhookDeliveryEngine engine = engineBuilder(
                repository, trackingQueue, (url, body, headers) -> new HttpResponse(200, "ok", null))
                .rateLimiter((k, c, r) -> allow.get())
                .build();

        for (int i = 0; i < 20; i++) {
            WebhookEvent evt = new WebhookEvent(
                    "evt-rl-prop-" + i, "ep-1", "ping", "{}", Map.of(), 0,
                    DeliveryStatus.PENDING, clock.instant(), null, null);
            repository.saveEvent(evt);
            assertFalse(engine.deliver(evt, "rh-" + i).shouldAcknowledge());
        }
        assertEquals(20, delays.size());
        assertEquals(1, delays.getFirst());
        assertTrue(delays.getLast() >= 4, "expected >= 4s delay after 20x 200ms slots, got " + delays.getLast());

        // A single successful acquisition must not wipe the pacing horizon for already-rescheduled backlog
        allow.set(true);
        WebhookEvent okEvt = new WebhookEvent(
                "evt-rl-ok", "ep-1", "ping", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null);
        repository.saveEvent(okEvt);
        assertTrue(engine.deliver(okEvt, "rh-ok").delivered());

        allow.set(false);
        WebhookEvent stillPaced = new WebhookEvent(
                "evt-rl-still-paced", "ep-1", "ping", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null);
        repository.saveEvent(stillPaced);
        engine.deliver(stillPaced, "rh-still-paced");
        assertTrue(delays.getLast() >= 4, "expected pacing horizon preserved, got " + delays.getLast());

        // Advancing past the horizon decays delay back to baseline (1s)
        clock.advance(Duration.ofSeconds(10));
        WebhookEvent afterDecay = new WebhookEvent(
                "evt-rl-after-decay", "ep-1", "ping", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null);
        repository.saveEvent(afterDecay);
        engine.deliver(afterDecay, "rh-after-decay");
        assertEquals(1, delays.getLast());
        engine.close();
    }
}
