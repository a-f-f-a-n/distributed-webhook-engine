package com.webhook.engine.port;

@FunctionalInterface
public interface EndpointCacheInvalidatorPort {
    void publishInvalidation(String endpointId);
}
