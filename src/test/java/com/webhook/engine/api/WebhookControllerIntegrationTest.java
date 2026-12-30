package com.webhook.engine.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.webhook.engine.port.WebhookHttpClientPort;
import com.webhook.engine.port.WebhookHttpClientPort.HttpResponse;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "webhook.engine.poll-interval-ms=60000"
})
@AutoConfigureMockMvc
class WebhookControllerIntegrationTest {

    @TestConfiguration
    static class StubHttpConfig {
        @Bean
        @Primary
        WebhookHttpClientPort stubHttpClient() {
            return (url, body, headers) -> new HttpResponse(200, "{\"received\":true}", null);
        }

        @Bean
        com.webhook.engine.port.WebhookQueuePort inMemoryQueue(java.time.Clock clock) {
            return new com.webhook.engine.adapter.memory.InMemoryWebhookQueueAdapter(clock);
        }

        @Bean
        com.webhook.engine.port.WebhookRepositoryPort inMemoryRepository() {
            return new com.webhook.engine.adapter.memory.InMemoryWebhookRepositoryAdapter();
        }

        @Bean
        com.webhook.engine.port.IdempotencyStorePort inMemoryIdempotency(java.time.Clock clock) {
            return new com.webhook.engine.adapter.memory.InMemoryIdempotencyStoreAdapter(clock);
        }

        @Bean
        com.webhook.engine.port.OutboxPort inMemoryOutbox(
                java.time.Clock clock,
                com.webhook.engine.port.WebhookRepositoryPort repository) {
            return new com.webhook.engine.adapter.memory.InMemoryOutboxAdapter(clock, repository);
        }
    }

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void createsEndpointDispatchesEnforcesAuthTenantIsolationAndSsrf() throws Exception {
        String createEndpointJson = """
                {
                  "targetUrl": "https://example.com/webhook",
                  "signingSecret": "whsec_integration_secret",
                  "maxRequestsPerSecond": 10,
                  "burstCapacity": 20
                }
                """;

        // Unauthenticated request -> 401
        mockMvc.perform(post("/api/v1/endpoints")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(createEndpointJson))
                .andExpect(status().isUnauthorized());

        // Authenticated request -> 201 Created, signingSecret redacted
        MvcResult endpointResult = mockMvc.perform(post("/api/v1/endpoints")
                        .header("X-Api-Key", "dev-api-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(createEndpointJson))
                .andExpect(status().isCreated())
                .andReturn();

        JsonNode endpointNode = objectMapper.readTree(endpointResult.getResponse().getContentAsString());
        String endpointId = endpointNode.get("id").asText();
        assertEquals("tenant-default", endpointNode.get("tenantId").asText());
        assertFalse(endpointNode.has("signingSecret"));

        // Cross-tenant read -> 403 Forbidden
        mockMvc.perform(get("/api/v1/endpoints/{endpointId}", endpointId)
                        .header("X-Api-Key", "tenant-b-key"))
                .andExpect(status().isForbidden());

        // SSRF blocked -> 400 Bad Request
        String ssrfJson = """
                {
                  "targetUrl": "http://169.254.169.254/latest/meta-data",
                  "signingSecret": "whsec_integration_secret",
                  "maxRequestsPerSecond": 10,
                  "burstCapacity": 20
                }
                """;
        mockMvc.perform(post("/api/v1/endpoints")
                        .header("X-Api-Key", "dev-api-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(ssrfJson))
                .andExpect(status().isBadRequest());

        // Reserved X-Webhook-* header override -> 400 Bad Request
        String reservedHeaderJson = """
                {
                  "endpointId": "%s",
                  "eventType": "customer.updated",
                  "payload": "{\\"ok\\":true}",
                  "headers": {"x-webhook-signature": "forged"}
                }
                """.formatted(endpointId);
        mockMvc.perform(post("/api/v1/webhooks/dispatch")
                        .header("X-Api-Key", "dev-api-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(reservedHeaderJson))
                .andExpect(status().isBadRequest());

        String dispatchJson = """
                {
                  "endpointId": "%s",
                  "eventType": "customer.updated",
                  "payload": "{\\"customerId\\":\\"cus_123\\"}"
                }
                """.formatted(endpointId);

        MvcResult dispatchResult = mockMvc.perform(post("/api/v1/webhooks/dispatch")
                        .header("X-Api-Key", "dev-api-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(dispatchJson))
                .andExpect(status().isAccepted())
                .andReturn();

        JsonNode dispatchNode = objectMapper.readTree(dispatchResult.getResponse().getContentAsString());
        String eventId = dispatchNode.get("eventId").asText();
        assertEquals("PENDING", dispatchNode.get("status").asText());

        mockMvc.perform(get("/api/v1/webhooks/{eventId}", eventId)
                        .header("X-Api-Key", "dev-api-key"))
                .andExpect(status().isOk());

        // Cross-tenant event read -> 403 Forbidden
        mockMvc.perform(get("/api/v1/webhooks/{eventId}", eventId)
                        .header("X-Api-Key", "tenant-b-key"))
                .andExpect(status().isForbidden());

        // Idempotency-Key: first request accepted (202)
        MvcResult firstIdem = mockMvc.perform(post("/api/v1/webhooks/dispatch")
                        .header("X-Api-Key", "dev-api-key")
                        .header("Idempotency-Key", "req-idem-123")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(dispatchJson))
                .andExpect(status().isAccepted())
                .andReturn();
        String firstEventId = objectMapper.readTree(firstIdem.getResponse().getContentAsString()).get("eventId").asText();

        // Same Idempotency-Key + same payload -> idempotent replay returning original eventId
        MvcResult replayIdem = mockMvc.perform(post("/api/v1/webhooks/dispatch")
                        .header("X-Api-Key", "dev-api-key")
                        .header("Idempotency-Key", "req-idem-123")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(dispatchJson))
                .andExpect(status().isAccepted())
                .andReturn();
        assertEquals(firstEventId, objectMapper.readTree(replayIdem.getResponse().getContentAsString()).get("eventId").asText());

        // Same Idempotency-Key + different payload -> 409 Conflict
        String conflictingJson = """
                {
                  "endpointId": "%s",
                  "eventType": "customer.updated",
                  "payload": "{\\"customerId\\":\\"cus_DIFFERENT\\"}"
                }
                """.formatted(endpointId);
        mockMvc.perform(post("/api/v1/webhooks/dispatch")
                        .header("X-Api-Key", "dev-api-key")
                        .header("Idempotency-Key", "req-idem-123")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(conflictingJson))
                .andExpect(status().isConflict());

        // Same Idempotency-Key + same payload + different custom header -> 409 Conflict
        String conflictingHeadersJson = """
                {
                  "endpointId": "%s",
                  "eventType": "customer.updated",
                  "payload": "{\\"customerId\\":\\"cus_123\\"}",
                  "headers": {"X-Source": "different"}
                }
                """.formatted(endpointId);
        mockMvc.perform(post("/api/v1/webhooks/dispatch")
                        .header("X-Api-Key", "dev-api-key")
                        .header("Idempotency-Key", "req-idem-123")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(conflictingHeadersJson))
                .andExpect(status().isConflict());

        mockMvc.perform(post("/api/v1/dlq/replay")
                        .header("X-Api-Key", "dev-api-key"))
                .andExpect(status().isOk());

        // Tenant-b has 0 outbox stats and cannot replay tenant-default entries
        MvcResult tenantBStats = mockMvc.perform(get("/api/v1/outbox/stats")
                        .header("X-Api-Key", "tenant-b-key"))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode statsNode = objectMapper.readTree(tenantBStats.getResponse().getContentAsString());
        assertEquals(0L, statsNode.get("pending").asLong());
        assertEquals(0L, statsNode.get("failed").asLong());
        assertEquals(0L, statsNode.get("sent").asLong());

        MvcResult tenantBReplay = mockMvc.perform(post("/api/v1/outbox/replay")
                        .header("X-Api-Key", "tenant-b-key"))
                .andExpect(status().isOk())
                .andReturn();
        assertEquals(0, objectMapper.readTree(tenantBReplay.getResponse().getContentAsString()).get("replayed").asInt());

        // Malformed multipart Content-Type without boundary -> 4xx Client Error (not 500)
        mockMvc.perform(post("/api/v1/endpoints")
                        .header("X-Api-Key", "dev-api-key")
                        .contentType(MediaType.MULTIPART_FORM_DATA)
                        .content("--broken"))
                .andExpect(status().is4xxClientError());

        // Cross-tenant dispatch returns 404 (no endpoint existence oracle)
        mockMvc.perform(post("/api/v1/webhooks/dispatch")
                        .header("X-Api-Key", "tenant-b-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(dispatchJson))
                .andExpect(status().isNotFound());

        // Header with CRLF injection -> 400 Bad Request
        String crlfHeaderJson = """
                {
                  "endpointId": "%s",
                  "eventType": "customer.updated",
                  "payload": "{\\"ok\\":true}",
                  "headers": {"X-Custom": "bad\\r\\nInjected: 1"}
                }
                """.formatted(endpointId);
        mockMvc.perform(post("/api/v1/webhooks/dispatch")
                        .header("X-Api-Key", "dev-api-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(crlfHeaderJson))
                .andExpect(status().isBadRequest());

        // 160 KiB of quote characters passes 200 KiB raw UTF-8 check, but doubles on JSON escaping (> 240 KiB SQS cap)
        String quoteHeavyPayload = "\"".repeat(160 * 1024);
        String oversizedSerializedJson = objectMapper.writeValueAsString(java.util.Map.of(
                "endpointId", endpointId,
                "eventType", "customer.updated",
                "payload", quoteHeavyPayload
        ));
        mockMvc.perform(post("/api/v1/webhooks/dispatch")
                        .header("X-Api-Key", "dev-api-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(oversizedSerializedJson))
                .andExpect(status().isBadRequest());

        // Disable endpoint via PATCH
        MvcResult patched = mockMvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders
                        .patch("/api/v1/endpoints/{endpointId}", endpointId)
                        .param("enabled", "false")
                        .header("X-Api-Key", "dev-api-key"))
                .andExpect(status().isOk())
                .andReturn();
        assertFalse(objectMapper.readTree(patched.getResponse().getContentAsString()).get("enabled").asBoolean());

        // Dispatching to disabled endpoint -> 409 Conflict
        mockMvc.perform(post("/api/v1/webhooks/dispatch")
                        .header("X-Api-Key", "dev-api-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(dispatchJson))
                .andExpect(status().isConflict());
    }
}
