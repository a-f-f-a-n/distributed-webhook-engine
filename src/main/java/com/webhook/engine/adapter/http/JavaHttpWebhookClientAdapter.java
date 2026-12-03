package com.webhook.engine.adapter.http;

import com.webhook.engine.port.WebhookHttpClientPort;
import com.webhook.engine.security.UrlValidator;
import com.webhook.engine.security.UrlValidator.ValidatedTarget;

import java.io.IOException;
import java.io.InputStream;
import java.net.Inet6Address;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.security.Security;
import java.time.Duration;
import java.util.Map;

public class JavaHttpWebhookClientAdapter implements WebhookHttpClientPort {

    private static final int MAX_RESPONSE_BYTES = 16 * 1024;

    static {
        // Bound JVM DNS cache TTL to mitigate long-lived stale entries while limiting instant rebinding
        Security.setProperty("networkaddress.cache.ttl", "30");
    }

    private final HttpClient httpClient;
    private final Duration requestTimeout;
    private final UrlValidator urlValidator;

    public JavaHttpWebhookClientAdapter(Duration connectTimeout, Duration requestTimeout) {
        this(connectTimeout, requestTimeout, new UrlValidator(false));
    }

    public JavaHttpWebhookClientAdapter(Duration connectTimeout, Duration requestTimeout, UrlValidator urlValidator) {
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(connectTimeout)
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
        this.requestTimeout = requestTimeout;
        this.urlValidator = urlValidator;
    }

    @Override
    public HttpResponse post(String url, String body, Map<String, String> headers) {
        ValidatedTarget target;
        try {
            target = urlValidator.validateAndResolve(url);
        } catch (IllegalArgumentException e) {
            return new HttpResponse(0, null, "Blocked URL: " + e.getMessage());
        }

        URI requestUri = target.uri();
        // For plain HTTP, pin the connection directly to the validated IP to eliminate TOCTOU DNS rebinding
        boolean pinnedHttp = "http".equalsIgnoreCase(requestUri.getScheme());
        String originalHostHeader = null;
        if (pinnedHttp) {
            String ipLiteral = target.resolvedAddress() instanceof Inet6Address
                    ? "[" + target.resolvedAddress().getHostAddress() + "]"
                    : target.resolvedAddress().getHostAddress();
            originalHostHeader = requestUri.getPort() > 0
                    ? requestUri.getHost() + ":" + requestUri.getPort()
                    : requestUri.getHost();
            try {
                requestUri = new URI(
                        requestUri.getScheme(),
                        requestUri.getUserInfo(),
                        ipLiteral,
                        requestUri.getPort(),
                        requestUri.getPath(),
                        requestUri.getQuery(),
                        requestUri.getFragment()
                );
            } catch (URISyntaxException e) {
                return new HttpResponse(0, null, "Invalid URI: " + e.getMessage());
            }
        }

        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(requestUri)
                .timeout(requestTimeout)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body));

        if (originalHostHeader != null) {
            builder.header("Host", originalHostHeader);
        }
        headers.forEach(builder::header);

        try {
            java.net.http.HttpResponse<InputStream> response =
                    httpClient.send(builder.build(), java.net.http.HttpResponse.BodyHandlers.ofInputStream());
            String boundedBody = readBounded(response.body());
            return new HttpResponse(response.statusCode(), boundedBody, null);
        } catch (IOException e) {
            return new HttpResponse(0, null, e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new HttpResponse(0, null, "Interrupted: " + e.getMessage());
        }
    }

    private String readBounded(InputStream in) throws IOException {
        if (in == null) {
            return null;
        }
        try (in) {
            byte[] buf = in.readNBytes(MAX_RESPONSE_BYTES);
            return new String(buf, StandardCharsets.UTF_8);
        }
    }
}
