package com.webhook.engine.adapter.postgres;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.webhook.engine.domain.DeliveryAttempt;
import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEndpoint;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.IdempotencyStorePort;
import com.webhook.engine.port.OutboxPort;
import com.webhook.engine.port.WebhookRepositoryPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

public class PostgresWebhookRepositoryAdapter implements WebhookRepositoryPort, OutboxPort, IdempotencyStorePort {

    private static final String EVENT_COLUMNS =
            "event_id, endpoint_id, event_type, payload, headers_json, attempt_count, replay_generation, version, status, created_at, generation_started_at, next_attempt_at, last_error";

    private final JdbcTemplate jdbc;
    private final ObjectMapper objectMapper;
    private final Clock clock;

    public PostgresWebhookRepositoryAdapter(JdbcTemplate jdbc, ObjectMapper objectMapper, Clock clock) {
        this.jdbc = Objects.requireNonNull(jdbc, "jdbc must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    @Override
    public void saveEndpoint(WebhookEndpoint endpoint) {
        jdbc.update("""
                INSERT INTO webhook_endpoints
                    (id, tenant_id, target_url, signing_secret, enabled, max_requests_per_second, burst_capacity, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (id) DO UPDATE SET
                    tenant_id = EXCLUDED.tenant_id,
                    target_url = EXCLUDED.target_url,
                    signing_secret = EXCLUDED.signing_secret,
                    enabled = EXCLUDED.enabled,
                    max_requests_per_second = EXCLUDED.max_requests_per_second,
                    burst_capacity = EXCLUDED.burst_capacity
                """,
                endpoint.id(),
                endpoint.tenantId(),
                endpoint.targetUrl(),
                endpoint.signingSecret(),
                endpoint.enabled(),
                endpoint.maxRequestsPerSecond(),
                endpoint.burstCapacity(),
                Timestamp.from(endpoint.createdAt())
        );
    }

    @Override
    public Optional<WebhookEndpoint> findEndpointById(String endpointId) {
        List<WebhookEndpoint> results = jdbc.query(
                "SELECT id, tenant_id, target_url, signing_secret, enabled, max_requests_per_second, burst_capacity, created_at FROM webhook_endpoints WHERE id = ?",
                endpointMapper(),
                endpointId
        );
        return results.stream().findFirst();
    }

    @Override
    public void saveEvent(WebhookEvent event) {
        jdbc.update("""
                INSERT INTO webhook_events
                    (event_id, endpoint_id, event_type, payload, headers_json, attempt_count, replay_generation, version, status, created_at, generation_started_at, next_attempt_at, last_error)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (event_id) DO UPDATE SET
                    attempt_count = EXCLUDED.attempt_count,
                    replay_generation = EXCLUDED.replay_generation,
                    version = EXCLUDED.version,
                    status = EXCLUDED.status,
                    generation_started_at = EXCLUDED.generation_started_at,
                    next_attempt_at = EXCLUDED.next_attempt_at,
                    last_error = EXCLUDED.last_error
                """,
                event.eventId(),
                event.endpointId(),
                event.eventType(),
                event.payload(),
                toJson(event.headers(), "headers"),
                event.attemptCount(),
                event.replayGeneration(),
                event.version(),
                event.status().name(),
                Timestamp.from(event.createdAt()),
                Timestamp.from(event.generationStartedAt()),
                event.nextAttemptAt() != null ? Timestamp.from(event.nextAttemptAt()) : null,
                event.lastError()
        );
    }

    @Override
    @Transactional
    public AcquireResult ingestAtomically(
            WebhookEvent event,
            String tenantId,
            String idempotencyKey,
            String requestFingerprint,
            Duration idempotencyTtl,
            IdempotencyStorePort idempotencyStore,
            OutboxPort outbox) {
        return ingestAtomically(event, tenantId, idempotencyKey, requestFingerprint, idempotencyTtl,
                idempotencyStore, outbox, null);
    }

    @Override
    @Transactional
    public AcquireResult ingestAtomically(
            WebhookEvent event,
            String tenantId,
            String idempotencyKey,
            String requestFingerprint,
            Duration idempotencyTtl,
            IdempotencyStorePort idempotencyStore,
            OutboxPort outbox,
            String preSerializedEventJson) {
        if (idempotencyKey != null && !idempotencyKey.isBlank()) {
            IdempotencyStorePort store = (idempotencyStore != null && idempotencyStore != this) ? idempotencyStore : this;
            AcquireResult res = store.tryAcquire(tenantId, idempotencyKey, requestFingerprint, event.eventId(), idempotencyTtl);
            if (res.outcome() != Outcome.ACQUIRED) {
                return res;
            }
        }
        saveEvent(event);
        if (outbox != null && outbox != this) {
            outbox.append(Destination.MAIN, 0, event, preSerializedEventJson);
        } else {
            append(Destination.MAIN, 0, event, preSerializedEventJson);
        }
        return AcquireResult.acquired();
    }

    @Override
    public Optional<WebhookEvent> tryClaimForDelivery(
            WebhookEvent expected,
            Instant now,
            Instant leaseUntil) {
        int updated = jdbc.update("""
                UPDATE webhook_events
                SET delivery_lease_until = ?,
                    version = version + 1
                WHERE event_id = ?
                  AND replay_generation = ?
                  AND version = ?
                  AND status IN ('PENDING', 'RETRY_SCHEDULED')
                  AND (delivery_lease_until IS NULL OR delivery_lease_until <= ?)
                """,
                Timestamp.from(leaseUntil),
                expected.eventId(),
                expected.replayGeneration(),
                expected.version(),
                Timestamp.from(now)
        );
        return updated > 0 ? Optional.of(expected.withLeaseClaim()) : Optional.empty();
    }

    @Override
    @Transactional
    public boolean transitionWithAttempt(
            WebhookEvent expectedCurrent,
            WebhookEvent next,
            DeliveryAttempt attempt) {
        if (!transitionEventState(expectedCurrent, next)) {
            return false;
        }
        if (attempt != null) {
            recordAttempt(attempt);
        }
        return true;
    }

    @Override
    @Transactional
    public boolean transitionAndOutbox(
            WebhookEvent expectedCurrent,
            WebhookEvent next,
            Destination destination,
            int delaySeconds,
            OutboxPort outbox) {
        return transitionAndOutbox(expectedCurrent, next, null, destination, delaySeconds, outbox);
    }

    @Override
    @Transactional
    public boolean transitionAndOutbox(
            WebhookEvent expectedCurrent,
            WebhookEvent next,
            DeliveryAttempt attempt,
            Destination destination,
            int delaySeconds,
            OutboxPort outbox) {
        if (!transitionEventState(expectedCurrent, next)) {
            return false;
        }
        if (attempt != null) {
            recordAttempt(attempt);
        }
        if (outbox != null && outbox != this) {
            outbox.append(destination, delaySeconds, next);
        } else {
            append(destination, delaySeconds, next);
        }
        return true;
    }

    @Override
    public boolean transitionEventState(WebhookEvent expectedCurrent, WebhookEvent next) {
        boolean isReplay = expectedCurrent.status() == DeliveryStatus.DEAD_LETTER
                && next.status() == DeliveryStatus.PENDING
                && next.replayGeneration() > expectedCurrent.replayGeneration();
        int updated = jdbc.update("""
                UPDATE webhook_events
                SET attempt_count = ?,
                    replay_generation = ?,
                    version = ?,
                    status = ?,
                    generation_started_at = ?,
                    next_attempt_at = ?,
                    last_error = ?,
                    delivery_lease_until = NULL
                WHERE event_id = ?
                  AND version = ?
                  AND (status NOT IN ('DELIVERED', 'DEAD_LETTER') OR (? AND status = 'DEAD_LETTER'))
                """,
                next.attemptCount(),
                next.replayGeneration(),
                next.version(),
                next.status().name(),
                Timestamp.from(next.generationStartedAt()),
                next.nextAttemptAt() != null ? Timestamp.from(next.nextAttemptAt()) : null,
                next.lastError(),
                expectedCurrent.eventId(),
                expectedCurrent.version(),
                isReplay
        );
        return updated > 0;
    }

    @Override
    public Optional<WebhookEvent> findEventById(String eventId) {
        List<WebhookEvent> results = jdbc.query(
                "SELECT " + EVENT_COLUMNS + " FROM webhook_events WHERE event_id = ?",
                eventMapper(),
                eventId
        );
        return results.stream().findFirst();
    }

    @Override
    public List<WebhookEvent> findDeadLettersForTenant(String tenantId, String endpointIdFilter, int limit) {
        StringBuilder sql = new StringBuilder("""
                SELECT e.event_id, e.endpoint_id, e.event_type, e.payload, e.headers_json,
                       e.attempt_count, e.replay_generation, e.version, e.status,
                       e.created_at, e.generation_started_at, e.next_attempt_at, e.last_error
                FROM webhook_events e
                JOIN webhook_endpoints ep ON e.endpoint_id = ep.id
                WHERE e.status = 'DEAD_LETTER'
                """);
        List<Object> params = new ArrayList<>();
        if (tenantId != null && !tenantId.isBlank()) {
            sql.append(" AND ep.tenant_id = ?");
            params.add(tenantId);
        }
        if (endpointIdFilter != null && !endpointIdFilter.isBlank()) {
            sql.append(" AND e.endpoint_id = ?");
            params.add(endpointIdFilter);
        }
        sql.append(" ORDER BY e.created_at ASC LIMIT ?");
        params.add(limit);
        return jdbc.query(sql.toString(), eventMapper(), params.toArray());
    }

    @Override
    public List<WebhookEvent> findStaleNonTerminalEvents(Instant staleCutoff, int limit) {
        Objects.requireNonNull(staleCutoff, "staleCutoff must not be null");
        if (limit <= 0) {
            return List.of();
        }
        Timestamp cutoffTs = Timestamp.from(staleCutoff);
        return jdbc.query(
                """
                SELECT e.event_id, e.endpoint_id, e.event_type, e.payload, e.headers_json,
                       e.attempt_count, e.replay_generation, e.version, e.status,
                       e.created_at, e.generation_started_at, e.next_attempt_at, e.last_error
                FROM webhook_events e
                WHERE e.status IN ('PENDING', 'RETRY_SCHEDULED')
                  AND COALESCE(e.next_attempt_at, e.generation_started_at, e.created_at) <= ?
                  AND (e.delivery_lease_until IS NULL OR e.delivery_lease_until <= ?)
                  AND NOT EXISTS (
                      SELECT 1 FROM webhook_outbox o
                      WHERE o.event_id = e.event_id
                        AND o.status IN ('PENDING', 'FAILED')
                  )
                ORDER BY COALESCE(e.next_attempt_at, e.generation_started_at, e.created_at) ASC
                LIMIT ?
                """,
                eventMapper(),
                cutoffTs,
                cutoffTs,
                limit
        );
    }

    @Override
    public void recordAttempt(DeliveryAttempt attempt) {
        jdbc.update("""
                INSERT INTO webhook_delivery_attempts
                    (event_id, replay_generation, attempt_number, http_status_code, success, error_message, latency_ms, attempted_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                attempt.eventId(),
                attempt.replayGeneration(),
                attempt.attemptNumber(),
                attempt.httpStatusCode(),
                attempt.success(),
                attempt.errorMessage(),
                attempt.latency().toMillis(),
                Timestamp.from(attempt.attemptedAt())
        );
    }

    @Override
    public List<DeliveryAttempt> findAttemptsByEventId(String eventId) {
        return jdbc.query(
                "SELECT event_id, replay_generation, attempt_number, http_status_code, success, error_message, latency_ms, attempted_at FROM webhook_delivery_attempts WHERE event_id = ? ORDER BY replay_generation ASC, attempt_number ASC",
                (rs, rowNum) -> new DeliveryAttempt(
                        rs.getString("event_id"),
                        rs.getInt("replay_generation"),
                        rs.getInt("attempt_number"),
                        rs.getInt("http_status_code"),
                        rs.getBoolean("success"),
                        rs.getString("error_message"),
                        Duration.ofMillis(rs.getLong("latency_ms")),
                        rs.getTimestamp("attempted_at").toInstant()
                ),
                eventId
        );
    }

    @Override
    @Transactional
    public AcquireResult tryAcquire(
            String tenantId,
            String idempotencyKey,
            String requestFingerprint,
            String eventId,
            Duration ttl) {
        Instant now = clock.instant();
        Instant expiresAt = now.plus(ttl);
        int inserted = jdbc.update("""
                INSERT INTO webhook_idempotency (tenant_id, idempotency_key, request_fingerprint, event_id, expires_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (tenant_id, idempotency_key) DO UPDATE
                SET request_fingerprint = EXCLUDED.request_fingerprint,
                    event_id = EXCLUDED.event_id,
                    expires_at = EXCLUDED.expires_at
                WHERE webhook_idempotency.expires_at <= ?
                """,
                tenantId, idempotencyKey, requestFingerprint, eventId, Timestamp.from(expiresAt), Timestamp.from(now)
        );
        if (inserted > 0) {
            return AcquireResult.acquired();
        }
        List<Map<String, Object>> existing = jdbc.queryForList(
                "SELECT request_fingerprint, event_id FROM webhook_idempotency WHERE tenant_id = ? AND idempotency_key = ?",
                tenantId, idempotencyKey
        );
        if (!existing.isEmpty()) {
            String fp = (String) existing.getFirst().get("request_fingerprint");
            String existingEventId = (String) existing.getFirst().get("event_id");
            if (requestFingerprint.equals(fp)) {
                return AcquireResult.replay(existingEventId);
            }
        }
        return AcquireResult.conflict();
    }

    @Override
    public void append(Destination destination, int delaySeconds, WebhookEvent event) {
        append(destination, delaySeconds, event, null);
    }

    @Override
    public void append(Destination destination, int delaySeconds, WebhookEvent event, String preSerializedJson) {
        Instant now = clock.instant();
        String payloadJson = preSerializedJson != null ? preSerializedJson : toJson(event, "WebhookEvent");
        jdbc.update("""
                INSERT INTO webhook_outbox (event_id, destination, delay_seconds, payload_json, status, attempts, available_at, created_at)
                VALUES (?, ?, ?, ?, 'PENDING', 0, ?, ?)
                """,
                event.eventId(),
                destination.name(),
                delaySeconds,
                payloadJson,
                Timestamp.from(now),
                Timestamp.from(now)
        );
    }

    @Override
    @Transactional
    public List<OutboxEntry> claimBatch(int limit, Duration leaseDuration) {
        Instant now = clock.instant();
        Timestamp nowTs = Timestamp.from(now);
        Timestamp leaseTs = Timestamp.from(now.plus(leaseDuration));
        String leaseToken = UUID.randomUUID().toString();

        return jdbc.query("""
                WITH claimed AS (
                    SELECT o.id, ep.tenant_id
                    FROM webhook_outbox o
                    LEFT JOIN webhook_events e ON e.event_id = o.event_id
                    LEFT JOIN webhook_endpoints ep ON ep.id = e.endpoint_id
                    WHERE o.status = 'PENDING'
                      AND o.available_at <= ?
                      AND (o.locked_until IS NULL OR o.locked_until <= ?)
                    ORDER BY o.id ASC
                    LIMIT ?
                    FOR UPDATE OF o SKIP LOCKED
                )
                UPDATE webhook_outbox o
                SET locked_until = ?, lease_token = ?
                FROM claimed
                WHERE o.id = claimed.id
                RETURNING o.id, o.event_id, o.destination, o.delay_seconds, o.payload_json, o.attempts, o.lease_token, claimed.tenant_id
                """,
                (rs, rowNum) -> new OutboxEntry(
                        rs.getLong("id"),
                        rs.getString("event_id"),
                        Destination.valueOf(rs.getString("destination")),
                        rs.getInt("delay_seconds"),
                        null,
                        rs.getString("payload_json"),
                        rs.getInt("attempts"),
                        rs.getString("lease_token"),
                        rs.getString("tenant_id")
                ),
                nowTs, nowTs, limit, leaseTs, leaseToken
        );
    }

    @Override
    public boolean markSent(long outboxId, String leaseToken) {
        int updated = jdbc.update(
                "UPDATE webhook_outbox SET status = 'SENT', locked_until = NULL, lease_token = NULL WHERE id = ? AND lease_token = ?",
                outboxId, leaseToken
        );
        return updated > 0;
    }

    @Override
    public int markSentBatch(List<Long> outboxIds, String leaseToken) {
        if (outboxIds == null || outboxIds.isEmpty() || leaseToken == null) {
            return 0;
        }
        Long[] idArray = outboxIds.toArray(new Long[0]);
        Integer updated = jdbc.execute((org.springframework.jdbc.core.ConnectionCallback<Integer>) con -> {
            try (var ps = con.prepareStatement(
                    "UPDATE webhook_outbox SET status = 'SENT', locked_until = NULL, lease_token = NULL WHERE lease_token = ? AND id = ANY(?)")) {
                java.sql.Array sqlArray = con.createArrayOf("bigint", idArray);
                try {
                    ps.setString(1, leaseToken);
                    ps.setArray(2, sqlArray);
                    return ps.executeUpdate();
                } finally {
                    sqlArray.free();
                }
            }
        });
        return updated != null ? updated : 0;
    }

    @Override
    public boolean markFailed(long outboxId, String leaseToken, Instant nextAvailableAt) {
        int updated = jdbc.update(
                "UPDATE webhook_outbox SET attempts = attempts + 1, available_at = ?, locked_until = NULL, lease_token = NULL WHERE id = ? AND lease_token = ?",
                Timestamp.from(nextAvailableAt),
                outboxId,
                leaseToken
        );
        return updated > 0;
    }

    @Override
    public boolean markDead(long outboxId, String leaseToken) {
        int updated = jdbc.update(
                "UPDATE webhook_outbox SET status = 'FAILED', locked_until = NULL, lease_token = NULL WHERE id = ? AND lease_token = ?",
                outboxId, leaseToken
        );
        return updated > 0;
    }

    @Override
    public int replayFailedOutbox(String tenantId) {
        return jdbc.update(
                """
                UPDATE webhook_outbox o
                SET status = 'PENDING', attempts = 0, available_at = ?, locked_until = NULL, lease_token = NULL
                FROM webhook_events e
                JOIN webhook_endpoints ep ON e.endpoint_id = ep.id
                WHERE o.event_id = e.event_id
                  AND o.status = 'FAILED'
                  AND ep.tenant_id = ?
                """,
                Timestamp.from(clock.instant()),
                tenantId
        );
    }

    @Override
    public long countByStatus(String status) {
        Long count = jdbc.queryForObject(
                "SELECT COUNT(*) FROM webhook_outbox WHERE status = ?",
                Long.class,
                status
        );
        return count != null ? count : 0L;
    }

    @Override
    public long countByStatus(String status, String tenantId) {
        Long count = jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM webhook_outbox o
                JOIN webhook_events e ON o.event_id = e.event_id
                JOIN webhook_endpoints ep ON e.endpoint_id = ep.id
                WHERE o.status = ?
                  AND ep.tenant_id = ?
                """,
                Long.class,
                status,
                tenantId
        );
        return count != null ? count : 0L;
    }

    @Override
    public int purgeSentOlderThan(Instant cutoff) {
        return jdbc.update(
                "DELETE FROM webhook_outbox WHERE status = 'SENT' AND created_at < ?",
                Timestamp.from(cutoff)
        );
    }

    @Override
    public int purgeExpired() {
        return jdbc.update(
                "DELETE FROM webhook_idempotency WHERE expires_at <= ?",
                Timestamp.from(clock.instant())
        );
    }

    private RowMapper<WebhookEndpoint> endpointMapper() {
        return (rs, rowNum) -> new WebhookEndpoint(
                rs.getString("id"),
                rs.getString("tenant_id"),
                rs.getString("target_url"),
                rs.getString("signing_secret"),
                rs.getBoolean("enabled"),
                rs.getInt("max_requests_per_second"),
                rs.getInt("burst_capacity"),
                rs.getTimestamp("created_at").toInstant()
        );
    }

    private RowMapper<WebhookEvent> eventMapper() {
        return (rs, rowNum) -> {
            Timestamp nextTs = rs.getTimestamp("next_attempt_at");
            Timestamp createdTs = rs.getTimestamp("created_at");
            Timestamp genStartedTs = rs.getTimestamp("generation_started_at");
            return new WebhookEvent(
                    rs.getString("event_id"),
                    rs.getString("endpoint_id"),
                    rs.getString("event_type"),
                    rs.getString("payload"),
                    deserializeHeaders(rs.getString("headers_json")),
                    rs.getInt("attempt_count"),
                    rs.getInt("replay_generation"),
                    rs.getLong("version"),
                    DeliveryStatus.valueOf(rs.getString("status")),
                    createdTs.toInstant(),
                    genStartedTs != null ? genStartedTs.toInstant() : createdTs.toInstant(),
                    nextTs != null ? nextTs.toInstant() : null,
                    rs.getString("last_error")
            );
        };
    }

    private String toJson(Object value, String label) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize " + label, e);
        }
    }

    private Map<String, String> deserializeHeaders(String json) {
        try {
            return objectMapper.readValue(json, new TypeReference<>() {});
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to deserialize headers", e);
        }
    }
}
