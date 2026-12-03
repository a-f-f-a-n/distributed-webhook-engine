package com.webhook.engine.port;

import java.util.Map;

public interface WebhookHttpClientPort {

    HttpResponse post(String url, String body, Map<String, String> headers);

    record HttpResponse(int statusCode, String body, String errorMessage) {
        public boolean is2xx() {
            return statusCode >= 200 && statusCode < 300;
        }
    }
}
