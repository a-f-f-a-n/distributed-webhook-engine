package com.webhook.engine.adapter.http;

import com.webhook.engine.port.WebhookHttpClientPort;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.util.Map;

public class JavaHttpWebhookClientAdapter implements WebhookHttpClientPort {

    private final HttpClient httpClient;
    private final Duration requestTimeout;

    public JavaHttpWebhookClientAdapter(Duration connectTimeout, Duration requestTimeout) {
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(connectTimeout)
                .build();
        this.requestTimeout = requestTimeout;
    }

    @Override
    public HttpResponse post(String url, String body, Map<String, String> headers) {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(requestTimeout)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body));

        headers.forEach(builder::header);

        try {
            java.net.http.HttpResponse<String> response =
                    httpClient.send(builder.build(), java.net.http.HttpResponse.BodyHandlers.ofString());
            return new HttpResponse(response.statusCode(), response.body(), null);
        } catch (IOException e) {
            return new HttpResponse(0, null, e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new HttpResponse(0, null, "Interrupted: " + e.getMessage());
        }
    }
}
