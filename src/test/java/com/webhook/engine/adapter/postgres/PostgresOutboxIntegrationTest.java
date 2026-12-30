package com.webhook.engine.adapter.postgres;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.webhook.engine.domain.DeliveryAttempt;
import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEndpoint;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.IdempotencyStorePort.Outcome;
import com.webhook.engine.port.OutboxPort.Destination;
import com.webhook.engine.support.MutableClock;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers(disabledWithoutDocker = true)
class PostgresOutboxIntegrationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("webhook_engine")
            .withUsername("webhook")
            .withPassword("webhook");

    private static DriverManagerDataSource dataSource;
    private static PostgresWebhookRepositoryAdapter adapter;
    private static MutableClock clock;

    @BeforeAll
    static void initDatabase() {
        dataSource = new DriverManagerDataSource(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        Flyway.configure().dataSource(dataSource).locations("classpath:db/migration").load().migrate();

        clock = new MutableClock(Instant.parse("2026-12-03T12:00:00Z"));
        adapter = new PostgresWebhookRepositoryAdapter(
                new JdbcTemplate(dataSource),
                new ObjectMapper().registerModule(new JavaTimeModule()),
                clock
        );
    }

    @Test
    void enforcesOptimisticStateTransitionsIdempotencyAndOutboxSkipLocked() {
        WebhookEndpoint ep = new WebhookEndpoint(
                "pg-ep-1", "tenant-pg", "https://example.com/pg", "enc:v1:secret",
                true, 10, 20, clock.instant()
        );
        adapter.saveEndpoint(ep);

        // Tenant-scoped idempotency: ACQUIRED -> REPLAY -> CONFLICT
        var first = adapter.tryAcquire("tenant-pg", "pg-key-1", "fp-a", "pg-evt-1", Duration.ofHours(1));
        assertEquals(Outcome.ACQUIRED, first.outcome());

        var replay = adapter.tryAcquire("tenant-pg", "pg-key-1", "fp-a", "pg-evt-other", Duration.ofHours(1));
        assertEquals(Outcome.REPLAY, replay.outcome());
        assertEquals("pg-evt-1", replay.existingEventId());

        var conflict = adapter.tryAcquire("tenant-pg", "pg-key-1", "fp-DIFFERENT", "pg-evt-other", Duration.ofHours(1));
        assertEquals(Outcome.CONFLICT, conflict.outcome());

        // Event state machine: PENDING -> DELIVERED succeeds, stale transition fails
        WebhookEvent pending = new WebhookEvent(
                "pg-evt-1", "pg-ep-1", "order.created", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null
        );
        adapter.saveEvent(pending);

        WebhookEvent delivered = pending.withDelivered();
        assertTrue(adapter.transitionEventState(pending, delivered));
        assertFalse(adapter.transitionEventState(pending, pending.withRetry(1, clock.instant(), "stale")));
        assertEquals(DeliveryStatus.DELIVERED, adapter.findEventById("pg-evt-1").orElseThrow().status());

        // Outbox SKIP LOCKED claim, failure backoff, and markSent
        adapter.append(Destination.MAIN, 0, pending);
        var claimed = adapter.claimBatch(10, Duration.ofSeconds(30));
        assertEquals(1, claimed.size());

        // Already leased -> second immediate claim returns empty
        assertTrue(adapter.claimBatch(10, Duration.ofSeconds(30)).isEmpty());

        // Mark failed -> available after 5s backoff
        assertTrue(adapter.markFailed(claimed.getFirst().id(), claimed.getFirst().leaseToken(), clock.instant().plusSeconds(5)));
        assertTrue(adapter.claimBatch(10, Duration.ofSeconds(30)).isEmpty());

        clock.advance(Duration.ofSeconds(6));
        var reclaimed = adapter.claimBatch(10, Duration.ofSeconds(30));
        assertEquals(1, reclaimed.size());
        assertTrue(adapter.markSent(reclaimed.getFirst().id(), reclaimed.getFirst().leaseToken()));
        assertTrue(adapter.claimBatch(10, Duration.ofSeconds(30)).isEmpty());

        // Failed outbox recovery: markDead -> count FAILED -> replayFailedOutbox -> reclaimable
        adapter.append(Destination.MAIN, 0, pending);
        var failedClaim = adapter.claimBatch(10, Duration.ofSeconds(30));
        assertEquals(1, failedClaim.size());
        assertTrue(adapter.markDead(failedClaim.getFirst().id(), failedClaim.getFirst().leaseToken()));
        assertEquals(1L, adapter.countByStatus("FAILED"));
        assertEquals(1, adapter.replayFailedOutbox("tenant-pg"));
        assertEquals(0L, adapter.countByStatus("FAILED"));
        var reclaimedAfterReplay = adapter.claimBatch(10, Duration.ofSeconds(30));
        assertEquals(1, reclaimedAfterReplay.size());
        assertFalse(adapter.markSent(reclaimedAfterReplay.getFirst().id(), "stale-lease-token"));
        assertTrue(adapter.markSent(reclaimedAfterReplay.getFirst().id(), reclaimedAfterReplay.getFirst().leaseToken()));
    }

    @Test
    void rollsBackIdempotencyEventAndOutboxTogetherOnFailure() {
        var txTemplate = new TransactionTemplate(new DataSourceTransactionManager(dataSource));

        WebhookEndpoint ep = new WebhookEndpoint(
                "pg-ep-rb", "tenant-rb", "https://example.com/rb", "enc:v1:secret",
                true, 10, 20, clock.instant()
        );
        adapter.saveEndpoint(ep);

        WebhookEvent rbEvent = new WebhookEvent(
                "pg-evt-rb", "pg-ep-rb", "order.created", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null
        );

        try {
            txTemplate.executeWithoutResult(status -> {
                adapter.ingestAtomically(rbEvent, "tenant-rb", "rb-key", "fp-rb", Duration.ofHours(1), adapter, adapter);
                throw new RuntimeException("simulated failure after ingest");
            });
        } catch (RuntimeException ignored) {
        }

        // Neither event nor idempotency key was persisted
        assertTrue(adapter.findEventById("pg-evt-rb").isEmpty());
        assertEquals(Outcome.ACQUIRED,
                adapter.tryAcquire("tenant-rb", "rb-key", "fp-DIFFERENT", "pg-evt-rb-2", Duration.ofHours(1)).outcome());

        // Atomic transition + attempt + outbox rollback
        WebhookEvent saved = new WebhookEvent(
                "pg-evt-tx-attempt", "pg-ep-rb", "order.created", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null
        );
        adapter.saveEvent(saved);
        WebhookEvent retried = saved.withRetry(1, clock.instant().plusSeconds(10), "503");
        var attempt = new DeliveryAttempt(
                "pg-evt-tx-attempt", 0, 1, 503, false, "HTTP 503", Duration.ofMillis(12), clock.instant()
        );
        try {
            txTemplate.executeWithoutResult(status -> {
                adapter.transitionAndOutbox(saved, retried, attempt, Destination.MAIN, 10, adapter);
                throw new RuntimeException("simulated failure after transitionWithAttempt");
            });
        } catch (RuntimeException ignored) {
        }
        assertEquals(DeliveryStatus.PENDING, adapter.findEventById("pg-evt-tx-attempt").orElseThrow().status());
        assertTrue(adapter.findAttemptsByEventId("pg-evt-tx-attempt").isEmpty());

        // Tenant-scoped DLQ query & retention pruning
        WebhookEvent deadEvt = saved.withDeadLetter(1, "HTTP 500");
        assertTrue(adapter.transitionEventState(saved, deadEvt));
        assertEquals(1, adapter.findDeadLettersForTenant("tenant-rb", null, 100).size());
        assertTrue(adapter.findDeadLettersForTenant("tenant-other", null, 100).isEmpty());

        adapter.append(Destination.MAIN, 0, deadEvt);
        var toPurge = adapter.claimBatch(10, Duration.ofSeconds(30));
        assertFalse(toPurge.isEmpty());
        assertTrue(adapter.markSent(toPurge.getFirst().id(), toPurge.getFirst().leaseToken()));

        clock.advance(Duration.ofHours(25));
        assertTrue(adapter.purgeSentOlderThan(clock.instant().minus(Duration.ofHours(24))) >= 1);
        assertTrue(adapter.purgeExpired() >= 1);

        // Single-upsert tryAcquire reclaims expired key atomically without prior purge
        var fresh = adapter.tryAcquire("tenant-upsert", "exp-key", "fp-old", "evt-old", Duration.ofSeconds(10));
        assertEquals(Outcome.ACQUIRED, fresh.outcome());
        clock.advance(Duration.ofSeconds(11));
        var reclaimedKey = adapter.tryAcquire("tenant-upsert", "exp-key", "fp-new", "evt-new", Duration.ofSeconds(10));
        assertEquals(Outcome.ACQUIRED, reclaimedKey.outcome());
        var replayNew = adapter.tryAcquire("tenant-upsert", "exp-key", "fp-new", "evt-ignored", Duration.ofSeconds(10));
        assertEquals(Outcome.REPLAY, replayNew.outcome());
        assertEquals("evt-new", replayNew.existingEventId());

        // preSerializedEventJson is stored directly in webhook_outbox
        WebhookEvent preSerEvt = new WebhookEvent(
                "pg-evt-preser", "pg-ep-rb", "order.created", "{\"pre\":true}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null
        );
        String customJson = "{\"eventId\":\"pg-evt-preser\",\"endpointId\":\"pg-ep-rb\",\"eventType\":\"order.created\",\"payload\":\"{\\\"pre\\\":true}\"}";
        var preSerRes = adapter.ingestAtomically(
                preSerEvt, "tenant-rb", "preser-key", "fp-preser", Duration.ofHours(1), adapter, adapter, customJson);
        assertEquals(Outcome.ACQUIRED, preSerRes.outcome());
        var claimedPreSer = adapter.claimBatch(10, Duration.ofSeconds(30)).stream()
                .filter(e -> "pg-evt-preser".equals(e.eventId()))
                .findFirst()
                .orElseThrow();
        assertEquals(customJson, claimedPreSer.rawPayloadJson());

        // markSentBatch updates matching lease token rows and ignores stale token
        adapter.append(Destination.MAIN, 0, preSerEvt);
        adapter.append(Destination.MAIN, 0, preSerEvt);
        var batchClaim = adapter.claimBatch(10, Duration.ofSeconds(30)).stream()
                .filter(e -> e.id() != claimedPreSer.id())
                .toList();
        assertEquals(2, batchClaim.size());
        var ids = batchClaim.stream().map(com.webhook.engine.port.OutboxPort.OutboxEntry::id).toList();
        String batchToken = batchClaim.getFirst().leaseToken();
        assertEquals(0, adapter.markSentBatch(ids, "stale-token"));
        assertEquals(2, adapter.markSentBatch(ids, batchToken));
    }

    @Test
    void reconcilesStaleNonTerminalEventsOnlyWhenNoPendingOrFailedOutboxExists() {
        Instant base = clock.instant();
        WebhookEndpoint ep = new WebhookEndpoint(
                "pg-ep-rec", "tenant-rec", "https://example.com/rec", "enc:v1:secret",
                true, 10, 20, base
        );
        adapter.saveEndpoint(ep);

        // Drain any earlier pending outbox rows from other tests so claims stay isolated
        for (var leftover : adapter.claimBatch(100, Duration.ofSeconds(30))) {
            adapter.markSent(leftover.id(), leftover.leaseToken());
        }

        // Event A: PENDING with PENDING outbox row -> excluded
        WebhookEvent evtPendingOutbox = new WebhookEvent(
                "pg-rec-pending-ob", "pg-ep-rec", "order.created", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, base, null, null);
        adapter.saveEvent(evtPendingOutbox);
        adapter.append(Destination.MAIN, 0, evtPendingOutbox);

        // Event B: PENDING with FAILED outbox row -> excluded
        WebhookEvent evtFailedOutbox = new WebhookEvent(
                "pg-rec-failed-ob", "pg-ep-rec", "order.created", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, base, null, null);
        adapter.saveEvent(evtFailedOutbox);
        adapter.append(Destination.MAIN, 0, evtFailedOutbox);
        var failedRow = adapter.claimBatch(20, Duration.ofSeconds(30)).stream()
                .filter(e -> "pg-rec-failed-ob".equals(e.eventId()))
                .findFirst().orElseThrow();
        assertTrue(adapter.markDead(failedRow.id(), failedRow.leaseToken()));

        // Event C: PENDING with SENT outbox row, past staleAfter -> RECONCILED
        WebhookEvent evtStranded = new WebhookEvent(
                "pg-rec-stranded", "pg-ep-rec", "order.created", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, base, null, null);
        adapter.saveEvent(evtStranded);
        adapter.append(Destination.MAIN, 0, evtStranded);
        var sentRowC = adapter.claimBatch(20, Duration.ofSeconds(30)).stream()
                .filter(e -> "pg-rec-stranded".equals(e.eventId()))
                .findFirst().orElseThrow();
        assertTrue(adapter.markSent(sentRowC.id(), sentRowC.leaseToken()));

        // Event D: PENDING with SENT outbox row, past staleAfter, BUT active lease -> excluded
        WebhookEvent evtLeased = new WebhookEvent(
                "pg-rec-leased", "pg-ep-rec", "order.created", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, base, null, null);
        adapter.saveEvent(evtLeased);
        adapter.append(Destination.MAIN, 0, evtLeased);
        var sentRowD = adapter.claimBatch(20, Duration.ofSeconds(30)).stream()
                .filter(e -> "pg-rec-leased".equals(e.eventId()))
                .findFirst().orElseThrow();
        assertTrue(adapter.markSent(sentRowD.id(), sentRowD.leaseToken()));

        // Event E: RETRY_SCHEDULED with SENT outbox row, future next_attempt_at -> excluded
        WebhookEvent evtFutureRetry = new WebhookEvent(
                "pg-rec-future", "pg-ep-rec", "order.created", "{}", Map.of(), 1,
                DeliveryStatus.RETRY_SCHEDULED, base, base.plus(Duration.ofMinutes(20)), "HTTP 503");
        adapter.saveEvent(evtFutureRetry);
        adapter.append(Destination.MAIN, 0, evtFutureRetry);
        var sentRowE = adapter.claimBatch(20, Duration.ofSeconds(30)).stream()
                .filter(e -> "pg-rec-future".equals(e.eventId()))
                .findFirst().orElseThrow();
        assertTrue(adapter.markSent(sentRowE.id(), sentRowE.leaseToken()));

        // Advance clock 6m past staleAfter (5m) and lease Event D into the future
        clock.advance(Duration.ofMinutes(6));
        assertTrue(adapter.tryClaimForDelivery(evtLeased, clock.instant(), clock.instant().plusSeconds(60)).isPresent());

        var registry = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        var reconciler = new com.webhook.engine.service.EventReconciler(
                adapter, adapter, Duration.ofMinutes(5), Duration.ofHours(24), 100, registry, clock);

        var staleIds = adapter.findStaleNonTerminalEvents(clock.instant().minus(Duration.ofMinutes(5)), 100).stream()
                .map(WebhookEvent::eventId)
                .toList();
        assertEquals(java.util.List.of("pg-rec-stranded"), staleIds);

        assertEquals(1, reconciler.reconcileStuckEvents());
        assertEquals(1L, adapter.findEventById("pg-rec-stranded").orElseThrow().version());
        assertEquals(0, reconciler.reconcileStuckEvents());
    }
}
