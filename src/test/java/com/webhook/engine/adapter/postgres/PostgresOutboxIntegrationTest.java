package com.webhook.engine.adapter.postgres;

import com.fasterxml.jackson.databind.ObjectMapper;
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
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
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

    private static PostgresWebhookRepositoryAdapter adapter;
    private static MutableClock clock;

    @BeforeAll
    static void initDatabase() {
        DriverManagerDataSource ds = new DriverManagerDataSource(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        Flyway.configure().dataSource(ds).locations("classpath:db/migration").load().migrate();

        clock = new MutableClock(Instant.parse("2026-12-03T12:00:00Z"));
        adapter = new PostgresWebhookRepositoryAdapter(
                new JdbcTemplate(ds),
                new ObjectMapper().registerModule(new com.fasterxml.jackson.datatype.jsr310.JavaTimeModule()),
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
        DriverManagerDataSource ds = new DriverManagerDataSource(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        var txTemplate = new org.springframework.transaction.support.TransactionTemplate(
                new org.springframework.jdbc.datasource.DataSourceTransactionManager(ds));
        var txAdapter = new PostgresWebhookRepositoryAdapter(
                new org.springframework.jdbc.core.JdbcTemplate(ds),
                new ObjectMapper().registerModule(new com.fasterxml.jackson.datatype.jsr310.JavaTimeModule()),
                clock
        );

        WebhookEndpoint ep = new WebhookEndpoint(
                "pg-ep-rb", "tenant-rb", "https://example.com/rb", "enc:v1:secret",
                true, 10, 20, clock.instant()
        );
        txAdapter.saveEndpoint(ep);

        WebhookEvent rbEvent = new WebhookEvent(
                "pg-evt-rb", "pg-ep-rb", "order.created", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null
        );

        try {
            txTemplate.executeWithoutResult(status -> {
                txAdapter.ingestAtomically(rbEvent, "tenant-rb", "rb-key", "fp-rb", Duration.ofHours(1), txAdapter, txAdapter);
                throw new RuntimeException("simulated failure after ingest");
            });
        } catch (RuntimeException ignored) {
        }

        // Neither event nor idempotency key was persisted
        assertTrue(txAdapter.findEventById("pg-evt-rb").isEmpty());
        assertEquals(Outcome.ACQUIRED,
                txAdapter.tryAcquire("tenant-rb", "rb-key", "fp-DIFFERENT", "pg-evt-rb-2", Duration.ofHours(1)).outcome());

        // Atomic transition + attempt + outbox rollback
        WebhookEvent saved = new WebhookEvent(
                "pg-evt-tx-attempt", "pg-ep-rb", "order.created", "{}", Map.of(), 0,
                DeliveryStatus.PENDING, clock.instant(), null, null
        );
        txAdapter.saveEvent(saved);
        WebhookEvent retried = saved.withRetry(1, clock.instant().plusSeconds(10), "503");
        var attempt = new com.webhook.engine.domain.DeliveryAttempt(
                "pg-evt-tx-attempt", 0, 1, 503, false, "HTTP 503", Duration.ofMillis(12), clock.instant()
        );
        try {
            txTemplate.executeWithoutResult(status -> {
                txAdapter.transitionAndOutbox(saved, retried, attempt, Destination.MAIN, 10, txAdapter);
                throw new RuntimeException("simulated failure after transitionWithAttempt");
            });
        } catch (RuntimeException ignored) {
        }
        assertEquals(DeliveryStatus.PENDING, txAdapter.findEventById("pg-evt-tx-attempt").orElseThrow().status());
        assertTrue(txAdapter.findAttemptsByEventId("pg-evt-tx-attempt").isEmpty());

        // Tenant-scoped DLQ query & retention pruning
        WebhookEvent deadEvt = saved.withDeadLetter(1, "HTTP 500");
        assertTrue(txAdapter.transitionEventState(saved, deadEvt));
        assertEquals(1, txAdapter.findDeadLettersForTenant("tenant-rb", null, 100).size());
        assertTrue(txAdapter.findDeadLettersForTenant("tenant-other", null, 100).isEmpty());

        clock.advance(Duration.ofHours(25));
        assertTrue(txAdapter.purgeSentOlderThan(clock.instant().minus(Duration.ofHours(24))) >= 1);
        assertTrue(txAdapter.purgeExpired() >= 1);
    }
}
