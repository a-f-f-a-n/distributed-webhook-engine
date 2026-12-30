package com.webhook.engine.adapter.http;

import com.webhook.engine.port.WebhookHttpClientPort;
import com.webhook.engine.resilience.HashedTimingWheel;
import com.webhook.engine.security.UrlValidator;
import org.apache.hc.client5.http.DnsResolver;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.core5.util.Timeout;

import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.security.Security;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

public class JavaHttpWebhookClientAdapter implements WebhookHttpClientPort, AutoCloseable {

    private static final int MAX_RESPONSE_BYTES = 16 * 1024;
    private static final int MAX_DRAIN_2XX_BYTES = 4096;
    private static final long DRAIN_2XX_TIMEOUT_MS = 150L;
    private static final int MAX_CONN_TOTAL = 128;
    private static final int MAX_CONN_PER_ROUTE = 32;

    static {
        Security.setProperty("networkaddress.cache.ttl", "30");
    }

    private final CloseableHttpClient httpClient;
    private final UrlValidator urlValidator;
    private final Duration totalDeadline;
    private final HashedTimingWheel deadlineWheel;

    public JavaHttpWebhookClientAdapter(Duration connectTimeout, Duration requestTimeout, UrlValidator urlValidator) {
        this.urlValidator = urlValidator;
        this.totalDeadline = connectTimeout.plus(requestTimeout).plusSeconds(1);
        this.deadlineWheel = new HashedTimingWheel(20, 512, "webhook-http-deadline");
        DnsResolver pinningResolver = new DnsResolver() {
            @Override
            public InetAddress[] resolve(String host) throws UnknownHostException {
                try {
                    return urlValidator.resolveAndValidateAll(host);
                } catch (IllegalArgumentException e) {
                    throw new UnknownHostException("Blocked URL: " + e.getMessage());
                }
            }

            @Override
            public String resolveCanonicalHostname(String host) throws UnknownHostException {
                resolve(host);
                return host;
            }
        };

        var connManager = PoolingHttpClientConnectionManagerBuilder.create()
                .setDnsResolver(pinningResolver)
                .setMaxConnTotal(MAX_CONN_TOTAL)
                .setMaxConnPerRoute(MAX_CONN_PER_ROUTE)
                .setDefaultConnectionConfig(ConnectionConfig.custom()
                        .setConnectTimeout(Timeout.of(connectTimeout))
                        .build())
                .build();

        RequestConfig requestConfig = RequestConfig.custom()
                .setResponseTimeout(Timeout.of(requestTimeout))
                .setRedirectsEnabled(false)
                .build();

        this.httpClient = HttpClients.custom()
                .setConnectionManager(connManager)
                .setDefaultRequestConfig(requestConfig)
                .disableAutomaticRetries()
                .build();
    }

    @Override
    public HttpResponse post(String url, String body, Map<String, String> headers) {
        URI targetUri;
        try {
            targetUri = urlValidator.parseAndValidateUri(url);
        } catch (IllegalArgumentException e) {
            return new HttpResponse(0, null, "Blocked URL: " + e.getMessage());
        }

        HttpPost post = new HttpPost(targetUri);
        post.setHeader("Content-Type", "application/json");
        post.setEntity(new StringEntity(body, ContentType.APPLICATION_JSON));

        headers.forEach((k, v) -> {
            if (!"host".equalsIgnoreCase(k) && !"content-length".equalsIgnoreCase(k)) {
                post.setHeader(k, v);
            }
        });

        AtomicBoolean deadlineExceeded = new AtomicBoolean(false);
        HashedTimingWheel.Timeout deadlineTimeout = deadlineWheel.schedule(() -> {
            deadlineExceeded.set(true);
            post.abort();
        }, totalDeadline.toMillis());

        try {
            return httpClient.execute(post, response -> {
                int code = response.getCode();
                if (code >= 200 && code < 300) {
                    var entity = response.getEntity();
                    if (entity != null) {
                        long contentLength = entity.getContentLength();
                        if (contentLength > MAX_DRAIN_2XX_BYTES) {
                            post.abort();
                        } else if (contentLength != 0) {
                            HashedTimingWheel.Timeout drainTimeout =
                                    deadlineWheel.schedule(post::abort, DRAIN_2XX_TIMEOUT_MS);
                            try {
                                drainBounded2xx(entity.getContent(), post);
                            } catch (IOException ignored) {
                                post.abort();
                            } finally {
                                drainTimeout.cancel();
                            }
                        }
                    }
                    return new HttpResponse(code, null, null);
                }
                String boundedBody = response.getEntity() != null
                        ? readBounded(response.getEntity().getContent(), post)
                        : null;
                return new HttpResponse(code, boundedBody, null);
            });
        } catch (IOException e) {
            if (deadlineExceeded.get()) {
                return new HttpResponse(0, null, "Request deadline exceeded after " + totalDeadline.toMillis() + "ms");
            }
            return new HttpResponse(0, null, e.getMessage());
        } finally {
            deadlineTimeout.cancel();
        }
    }

    @PreDestroy
    @Override
    public void close() throws IOException {
        deadlineWheel.close();
        httpClient.close();
    }

    private void drainBounded2xx(InputStream in, HttpPost post) throws IOException {
        if (in == null) {
            return;
        }
        try (in) {
            byte[] buf = new byte[1024];
            int total = 0;
            int read;
            while ((read = in.read(buf)) != -1) {
                total += read;
                if (total > MAX_DRAIN_2XX_BYTES) {
                    post.abort();
                    return;
                }
            }
        }
    }

    private String readBounded(InputStream in, HttpPost post) throws IOException {
        if (in == null) {
            return null;
        }
        try (in) {
            byte[] buf = in.readNBytes(MAX_RESPONSE_BYTES + 1);
            if (buf.length > MAX_RESPONSE_BYTES) {
                post.abort();
                return new String(buf, 0, MAX_RESPONSE_BYTES, StandardCharsets.UTF_8);
            }
            return new String(buf, StandardCharsets.UTF_8);
        }
    }
}
