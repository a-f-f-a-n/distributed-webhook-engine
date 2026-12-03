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
    }

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void createsEndpointAndDispatchesWebhook() throws Exception {
        String createEndpointJson = """
                {
                  "tenantId": "tenant-integration",
                  "targetUrl": "https://example.com/webhook",
                  "signingSecret": "whsec_integration",
                  "maxRequestsPerSecond": 10,
                  "burstCapacity": 20
                }
                """;

        MvcResult endpointResult = mockMvc.perform(post("/api/v1/endpoints")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(createEndpointJson))
                .andExpect(status().isCreated())
                .andReturn();

        JsonNode endpointNode = objectMapper.readTree(endpointResult.getResponse().getContentAsString());
        String endpointId = endpointNode.get("id").asText();

        String dispatchJson = """
                {
                  "endpointId": "%s",
                  "eventType": "customer.updated",
                  "payload": "{\\"customerId\\":\\"cus_123\\"}"
                }
                """.formatted(endpointId);

        MvcResult dispatchResult = mockMvc.perform(post("/api/v1/webhooks/dispatch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(dispatchJson))
                .andExpect(status().isAccepted())
                .andReturn();

        JsonNode dispatchNode = objectMapper.readTree(dispatchResult.getResponse().getContentAsString());
        String eventId = dispatchNode.get("eventId").asText();
        assertEquals("PENDING", dispatchNode.get("status").asText());

        mockMvc.perform(get("/api/v1/webhooks/{eventId}", eventId))
                .andExpect(status().isOk());

        // Idempotency-Key: first request accepted (202)
        MvcResult firstIdem = mockMvc.perform(post("/api/v1/webhooks/dispatch")
                        .header("Idempotency-Key", "req-idem-123")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(dispatchJson))
                .andExpect(status().isAccepted())
                .andReturn();
        String firstEventId = objectMapper.readTree(firstIdem.getResponse().getContentAsString()).get("eventId").asText();

        // Same Idempotency-Key + same payload -> idempotent replay returning original eventId
        MvcResult replayIdem = mockMvc.perform(post("/api/v1/webhooks/dispatch")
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
                        .header("Idempotency-Key", "req-idem-123")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(conflictingJson))
                .andExpect(status().isConflict());

        mockMvc.perform(post("/api/v1/dlq/replay"))
                .andExpect(status().isOk());
    }
}
