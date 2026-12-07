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
        server.setExecutor(java.util.concurrent.Executors.newCachedThreadPool());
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
            exchange.sendResponseHeaders(500, resp.length);
            exchange.getResponseBody().write(resp);
            exchange.close();
        });
        server.createContext("/trickle-500", exchange -> {
            exchange.sendResponseHeaders(500, 0);
            try {
                for (int i = 0; i < 30; i++) {
                    exchange.getResponseBody().write('x');
                    exchange.getResponseBody().flush();
                    Thread.sleep(200);
                }
            } catch (Exception ignored) {
            } finally {
                exchange.close();
            }
        });
        server.createContext("/trickle-200", exchange -> {
            exchange.sendResponseHeaders(200, 0);
            try {
                for (int i = 0; i < 20; i++) {
                    exchange.getResponseBody().write('x');
                    exchange.getResponseBody().flush();
                    Thread.sleep(250);
                }
            } catch (Exception ignored) {
            } finally {
                exchange.close();
            }
        });
        server.start();
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
    }

    @Test
    void deliversHttpPostWithoutRestrictedHeaderErrorAndDoesNotFollowRedirects() throws Exception {
        try (JavaHttpWebhookClientAdapter localClient = new JavaHttpWebhookClientAdapter(
                Duration.ofSeconds(2), Duration.ofSeconds(2), new UrlValidator(true))) {

            HttpResponse ok = localClient.post("http://127.0.0.1:" + port + "/ok", "{\"ping\":1}",
                    Map.of("X-Webhook-Signature", "t=1,v1=abc"));
            assertEquals(200, ok.statusCode());
            assertEquals(null, ok.body());

            HttpResponse redirect = localClient.post("http://127.0.0.1:" + port + "/redirect", "{}", Map.of());
            assertEquals(302, redirect.statusCode());

            HttpResponse large = localClient.post("http://127.0.0.1:" + port + "/large", "{}", Map.of());
            assertEquals(500, large.statusCode());
            assertEquals(16 * 1024, large.body().length());
        }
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

    @Test
    void abortsTricklingNon2xxResponseAtWallClockDeadline() throws Exception {
        try (JavaHttpWebhookClientAdapter client = new JavaHttpWebhookClientAdapter(
                Duration.ofMillis(200), Duration.ofMillis(500), new UrlValidator(true))) {
            long startNanos = System.nanoTime();
            HttpResponse response = client.post("http://127.0.0.1:" + port + "/trickle-500", "{}", Map.of());
            long elapsedMs = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

            assertEquals(0, response.statusCode());
            assertTrue(response.errorMessage().contains("deadline exceeded"),
                    "Expected deadline exceeded message, got: " + response.errorMessage());
            assertTrue(elapsedMs < 3500, "Expected wall-clock deadline abort < 3.5s, took " + elapsedMs + "ms");
        }
    }

    @Test
    void skipsReadingSlow2xxResponseBody() throws Exception {
        try (JavaHttpWebhookClientAdapter client = new JavaHttpWebhookClientAdapter(
                Duration.ofMillis(500), Duration.ofSeconds(2), new UrlValidator(true))) {
            long startNanos = System.nanoTime();
            HttpResponse response = client.post("http://127.0.0.1:" + port + "/trickle-200", "{}", Map.of());
            long elapsedMs = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

            assertEquals(200, response.statusCode());
            assertEquals(null, response.body());
            assertTrue(elapsedMs < 2000, "Expected 2xx to return without reading slow body, took " + elapsedMs + "ms");
        }
    }
}
