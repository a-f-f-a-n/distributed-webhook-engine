package com.webhook.engine.adapter.http;

import com.sun.net.httpserver.HttpServer;
import com.webhook.engine.port.WebhookHttpClientPort.HttpResponse;
import com.webhook.engine.security.UrlValidator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JavaHttpWebhookClientAdapterTest {

    private HttpServer server;
    private int port;

    @BeforeEach
    void startServer() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        port = server.getAddress().getPort();
        server.createContext("/ok", exchange -> {
            byte[] resp = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, resp.length);
            exchange.getResponseBody().write(resp);
            exchange.close();
        });
        server.createContext("/redirect", exchange -> {
            exchange.getResponseHeaders().add("Location", "http://127.0.0.1:" + port + "/ok");
            exchange.sendResponseHeaders(302, -1);
            exchange.close();
        });
        server.createContext("/large", exchange -> {
            byte[] resp = "A".repeat(32 * 1024).getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, resp.length);
            exchange.getResponseBody().write(resp);
            exchange.close();
        });
        server.start();
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
    }

    @Test
    void deliversHttpPostWithoutRestrictedHeaderErrorAndDoesNotFollowRedirects() {
        JavaHttpWebhookClientAdapter localClient = new JavaHttpWebhookClientAdapter(
                Duration.ofSeconds(2), Duration.ofSeconds(2), new UrlValidator(true));

        HttpResponse ok = localClient.post("http://127.0.0.1:" + port + "/ok", "{\"ping\":1}",
                Map.of("X-Webhook-Signature", "t=1,v1=abc"));
        assertEquals(200, ok.statusCode());
        assertEquals("{\"ok\":true}", ok.body());

        HttpResponse redirect = localClient.post("http://127.0.0.1:" + port + "/redirect", "{}", Map.of());
        assertEquals(302, redirect.statusCode());

        HttpResponse large = localClient.post("http://127.0.0.1:" + port + "/large", "{}", Map.of());
        assertEquals(200, large.statusCode());
        assertEquals(16 * 1024, large.body().length());
    }

    @Test
    void blocksLoopbackWhenPrivateTargetsDisallowed() {
        JavaHttpWebhookClientAdapter strictClient = new JavaHttpWebhookClientAdapter(
                Duration.ofSeconds(2), Duration.ofSeconds(2), new UrlValidator(false));

        HttpResponse blocked = strictClient.post("http://127.0.0.1:" + port + "/ok", "{}", Map.of());
        assertEquals(0, blocked.statusCode());
        assertTrue(blocked.errorMessage().contains("Blocked URL"));
    }

    @Test
    void blocksDnsRebindingAtConnectTime() {
        UrlValidator rebindingValidator = new UrlValidator(false) {
            private int calls = 0;

            @Override
            public ValidatedTarget validateAndResolve(String rawUrl) {
                return new ValidatedTarget(java.net.URI.create(rawUrl),
                        java.net.InetAddress.getLoopbackAddress());
            }

            @Override
            public java.net.InetAddress[] resolveAndValidateAll(String host) throws java.net.UnknownHostException {
                calls++;
                throw new IllegalArgumentException("Blocked destination IP address for host: " + host + " (call " + calls + ")");
            }
        };
        JavaHttpWebhookClientAdapter client = new JavaHttpWebhookClientAdapter(
                Duration.ofSeconds(2), Duration.ofSeconds(2), rebindingValidator);

        HttpResponse blocked = client.post("https://rebind.example.com:" + port + "/ok", "{}", Map.of());
        assertEquals(0, blocked.statusCode());
        assertTrue(blocked.errorMessage().contains("Blocked destination IP address"));
    }
}
