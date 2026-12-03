package com.webhook.engine.adapter.postgres;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.webhook.engine.domain.DeliveryAttempt;
import com.webhook.engine.domain.DeliveryStatus;
import com.webhook.engine.domain.WebhookEndpoint;
import com.webhook.engine.domain.WebhookEvent;
import com.webhook.engine.port.WebhookRepositoryPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import java.sql.Timestamp;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

public class PostgresWebhookRepositoryAdapter implements WebhookRepositoryPort {

    private final JdbcTemplate jdbc;
    private final ObjectMapper objectMapper;

    public PostgresWebhookRepositoryAdapter(JdbcTemplate jdbc, ObjectMapper objectMapper) {
        this.jdbc = Objects.requireNonNull(jdbc, "jdbc must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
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
                    (event_id, endpoint_id, event_type, payload, headers_json, attempt_count, status, created_at, next_attempt_at, last_error)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (event_id) DO UPDATE SET
                    attempt_count = EXCLUDED.attempt_count,
                    status = EXCLUDED.status,
                    next_attempt_at = EXCLUDED.next_attempt_at,
                    last_error = EXCLUDED.last_error
                """,
                event.eventId(),
                event.endpointId(),
                event.eventType(),
                event.payload(),
                serializeHeaders(event.headers()),
                event.attemptCount(),
                event.status().name(),
                Timestamp.from(event.createdAt()),
                event.nextAttemptAt() != null ? Timestamp.from(event.nextAttemptAt()) : null,
                event.lastError()
        );
    }

    @Override
    public Optional<WebhookEvent> findEventById(String eventId) {
        List<WebhookEvent> results = jdbc.query(
                "SELECT event_id, endpoint_id, event_type, payload, headers_json, attempt_count, status, created_at, next_attempt_at, last_error FROM webhook_events WHERE event_id = ?",
                eventMapper(),
                eventId
        );
        return results.stream().findFirst();
    }

    @Override
    public List<WebhookEvent> findEventsByStatus(DeliveryStatus status) {
        return jdbc.query(
                "SELECT event_id, endpoint_id, event_type, payload, headers_json, attempt_count, status, created_at, next_attempt_at, last_error FROM webhook_events WHERE status = ?",
                eventMapper(),
                status.name()
        );
    }

    @Override
    public void recordAttempt(DeliveryAttempt attempt) {
        jdbc.update("""
                INSERT INTO webhook_delivery_attempts
                    (event_id, attempt_number, http_status_code, success, error_message, latency_ms, attempted_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                attempt.eventId(),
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
                "SELECT event_id, attempt_number, http_status_code, success, error_message, latency_ms, attempted_at FROM webhook_delivery_attempts WHERE event_id = ? ORDER BY attempt_number ASC",
                (rs, rowNum) -> new DeliveryAttempt(
                        rs.getString("event_id"),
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
            return new WebhookEvent(
                    rs.getString("event_id"),
                    rs.getString("endpoint_id"),
                    rs.getString("event_type"),
                    rs.getString("payload"),
                    deserializeHeaders(rs.getString("headers_json")),
                    rs.getInt("attempt_count"),
                    DeliveryStatus.valueOf(rs.getString("status")),
                    rs.getTimestamp("created_at").toInstant(),
                    nextTs != null ? nextTs.toInstant() : null,
                    rs.getString("last_error")
            );
        };
    }

    private String serializeHeaders(Map<String, String> headers) {
        try {
            return objectMapper.writeValueAsString(headers);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize headers", e);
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
