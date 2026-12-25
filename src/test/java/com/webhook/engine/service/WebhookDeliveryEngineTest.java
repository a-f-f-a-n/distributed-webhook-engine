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
        WebhookEndpoint tenantBEndpoint = new WebhookEndpoint(
                "ep-2", "tenant-2", "https://hooks.tenant2.com/events",
                "whsec_2", true, 50, 50, clock.instant()
        );
        repository.saveEndpoint(tenantBEndpoint);

        java.util.List<String> deliveredOrder = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
        java.util.concurrent.CountDownLatch tenant2Started = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch latch = new java.util.concurrent.CountDownLatch(14);
        WebhookHttpClientPort recordingClient = (url, body, headers) -> {
            String eventId = headers.get(WebhookDeliveryEngine.HEADER_EVENT_ID);
            if (eventId.startsWith("t2-")) {
                tenant2Started.countDown();
            } else {
                try {
                    assertTrue(tenant2Started.await(5, java.util.concurrent.TimeUnit.SECONDS),
                            "tenant-2 should be interleaved ahead of tenant-1 backlog");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            }
            deliveredOrder.add(eventId);
            latch.countDown();
            return new HttpResponse(200, "ok", null);
        };

        WebhookDeliveryEngine engine = engineBuilder(repository, queue, recordingClient).maxAttempts(3).build();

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

        // Single non-blocking pollAndDeliver batch dispatches all 14 concurrently
        engine.pollAndDeliver();
        assertTrue(latch.await(5, java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(14, deliveredOrder.size());
        assertTrue(deliveredOrder.contains("t2-1"));
        assertTrue(deliveredOrder.contains("t2-2"));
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
        com.webhook.engine.port.WebhookRepositoryPort countingRepo = new com.webhook.engine.port.WebhookRepositoryPort() {
            @Override public void saveEndpoint(WebhookEndpoint ep) { repository.saveEndpoint(ep); }
            @Override public java.util.Optional<WebhookEndpoint> findEndpointById(String id) {
                lookups.incrementAndGet();
                return repository.findEndpointById(id);
            }
            @Override public void saveEvent(WebhookEvent ev) { repository.saveEvent(ev); }
            @Override public java.util.Optional<WebhookEvent> tryClaimForDelivery(WebhookEvent cur, Instant now, Instant leaseUntil) {
                return repository.tryClaimForDelivery(cur, now, leaseUntil);
            }
            @Override public boolean transitionEventState(WebhookEvent cur, WebhookEvent nxt) { return repository.transitionEventState(cur, nxt); }
            @Override public com.webhook.engine.port.IdempotencyStorePort.AcquireResult ingestAtomically(
                    WebhookEvent e, String t, String k, String fp, java.time.Duration ttl,
                    com.webhook.engine.port.IdempotencyStorePort id, com.webhook.engine.port.OutboxPort ob) {
                return repository.ingestAtomically(e, t, k, fp, ttl, id, ob);
            }
            @Override public boolean transitionWithAttempt(WebhookEvent c, WebhookEvent n, com.webhook.engine.domain.DeliveryAttempt a) {
                return repository.transitionWithAttempt(c, n, a);
            }
            @Override public boolean transitionAndOutbox(WebhookEvent c, WebhookEvent n, com.webhook.engine.domain.DeliveryAttempt a,
                    com.webhook.engine.port.OutboxPort.Destination d, int delay, com.webhook.engine.port.OutboxPort ob) {
                return repository.transitionAndOutbox(c, n, a, d, delay, ob);
            }
            @Override public java.util.Optional<WebhookEvent> findEventById(String id) { return repository.findEventById(id); }
            @Override public java.util.List<WebhookEvent> findEventsByStatus(DeliveryStatus s) { return repository.findEventsByStatus(s); }
            @Override public java.util.List<WebhookEvent> findDeadLettersForTenant(String t, String ep, int l) {
                return repository.findDeadLettersForTenant(t, ep, l);
            }
            @Override public void recordAttempt(com.webhook.engine.domain.DeliveryAttempt a) { repository.recordAttempt(a); }
            @Override public java.util.List<com.webhook.engine.domain.DeliveryAttempt> findAttemptsByEventId(String id) { return repository.findAttemptsByEventId(id); }
        };

        java.util.concurrent.CountDownLatch delivered = new java.util.concurrent.CountDownLatch(1);
        WebhookDeliveryEngine engine = engineBuilder(
                countingRepo, queue, (url, body, headers) -> {
                    delivered.countDown();
                    return new HttpResponse(200, "ok", null);
                }).maxAttempts(3).build();

        WebhookEvent event = new WebhookEvent(
                "evt-cache", "ep-1", "ping", "{}", Map.of(), 0, DeliveryStatus.PENDING, clock.instant(), null, null
        );
        engine.submit(event);
        engine.pollAndDeliver();
        try {
            assertTrue(delivered.await(5, java.util.concurrent.TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }

        // submit + pollAndDeliver + deliver should only hit repository.findEndpointById once!
        assertEquals(1, lookups.get());

        // After 31s TTL expiry, next lookup refreshes from repository
        clock.advance(Duration.ofSeconds(31));
        WebhookEvent event2 = new WebhookEvent(
                "evt-cache-2", "ep-1", "ping", "{}", Map.of(), 0, DeliveryStatus.PENDING, clock.instant(), null, null
        );
        repository.saveEvent(event2);
        engine.deliver(event2);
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
}
