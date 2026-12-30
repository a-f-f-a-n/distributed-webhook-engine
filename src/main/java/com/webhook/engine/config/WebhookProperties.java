package com.webhook.engine.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.util.HashMap;
import java.util.Map;

@Validated
@ConfigurationProperties(prefix = "webhook")
public class WebhookProperties {

    public static final String DEFAULT_DEV_ENCRYPTION_KEY = "dev-only-change-me-in-production";

    @Valid @NotNull
    private Engine engine = new Engine();
    @Valid @NotNull
    private Aws aws = new Aws();
    @Valid @NotNull
    private Security security = new Security();
    @Valid @NotNull
    private Redis redis = new Redis();
    @Valid @NotNull
    private Reconciler reconciler = new Reconciler();

    public Engine getEngine() { return engine; }
    public void setEngine(Engine engine) { this.engine = engine != null ? engine : new Engine(); }
    public Aws getAws() { return aws; }
    public void setAws(Aws aws) { this.aws = aws != null ? aws : new Aws(); }
    public Security getSecurity() { return security; }
    public void setSecurity(Security security) { this.security = security != null ? security : new Security(); }
    public Redis getRedis() { return redis; }
    public void setRedis(Redis redis) { this.redis = redis != null ? redis : new Redis(); }
    public Reconciler getReconciler() { return reconciler; }
    public void setReconciler(Reconciler reconciler) { this.reconciler = reconciler != null ? reconciler : new Reconciler(); }

    public static class Engine {
        @Min(1)
        private int maxAttempts = 5;
        @Min(1)
        private long baseBackoffMs = 500;
        @Min(1)
        private long maxBackoffMs = 60_000;
        @DecimalMin("1.0")
        private double backoffMultiplier = 2.0;
        @Min(1)
        private int circuitBreakerFailureThreshold = 5;
        @Min(1)
        private long circuitBreakerOpenDurationMs = 30_000;
        @Min(1)
        private int circuitBreakerHalfOpenSuccessThreshold = 2;
        @Min(1)
        private long httpConnectTimeoutMs = 3_000;
        @Min(1)
        private long httpRequestTimeoutMs = 5_000;
        @Min(1)
        private long maxEventAgeHours = 24;
        @Min(1)
        private int maxInFlightDeliveries = 32;
        private boolean adaptiveConcurrencyEnabled = true;
        @Min(1)
        private int perEndpointInitialConcurrency = 8;
        @Min(1)
        private int perEndpointMinConcurrency = 2;
        @Min(1)
        private int perEndpointMaxConcurrency = 16;
        @DecimalMin("0.01")
        private double vegasRttEwmaAlpha = 0.2;

        public int getMaxAttempts() { return maxAttempts; }
        public void setMaxAttempts(int maxAttempts) { this.maxAttempts = maxAttempts; }
        public long getBaseBackoffMs() { return baseBackoffMs; }
        public void setBaseBackoffMs(long baseBackoffMs) { this.baseBackoffMs = baseBackoffMs; }
        public long getMaxBackoffMs() { return maxBackoffMs; }
        public void setMaxBackoffMs(long maxBackoffMs) { this.maxBackoffMs = maxBackoffMs; }
        public double getBackoffMultiplier() { return backoffMultiplier; }
        public void setBackoffMultiplier(double backoffMultiplier) { this.backoffMultiplier = backoffMultiplier; }
        public int getCircuitBreakerFailureThreshold() { return circuitBreakerFailureThreshold; }
        public void setCircuitBreakerFailureThreshold(int circuitBreakerFailureThreshold) {
            this.circuitBreakerFailureThreshold = circuitBreakerFailureThreshold;
        }
        public long getCircuitBreakerOpenDurationMs() { return circuitBreakerOpenDurationMs; }
        public void setCircuitBreakerOpenDurationMs(long circuitBreakerOpenDurationMs) {
            this.circuitBreakerOpenDurationMs = circuitBreakerOpenDurationMs;
        }
        public int getCircuitBreakerHalfOpenSuccessThreshold() { return circuitBreakerHalfOpenSuccessThreshold; }
        public void setCircuitBreakerHalfOpenSuccessThreshold(int circuitBreakerHalfOpenSuccessThreshold) {
            this.circuitBreakerHalfOpenSuccessThreshold = circuitBreakerHalfOpenSuccessThreshold;
        }
        public long getHttpConnectTimeoutMs() { return httpConnectTimeoutMs; }
        public void setHttpConnectTimeoutMs(long httpConnectTimeoutMs) { this.httpConnectTimeoutMs = httpConnectTimeoutMs; }
        public long getHttpRequestTimeoutMs() { return httpRequestTimeoutMs; }
        public void setHttpRequestTimeoutMs(long httpRequestTimeoutMs) { this.httpRequestTimeoutMs = httpRequestTimeoutMs; }
        public long getMaxEventAgeHours() { return maxEventAgeHours; }
        public void setMaxEventAgeHours(long maxEventAgeHours) { this.maxEventAgeHours = maxEventAgeHours; }
        public int getMaxInFlightDeliveries() { return maxInFlightDeliveries; }
        public void setMaxInFlightDeliveries(int maxInFlightDeliveries) { this.maxInFlightDeliveries = maxInFlightDeliveries; }
        public boolean isAdaptiveConcurrencyEnabled() { return adaptiveConcurrencyEnabled; }
        public void setAdaptiveConcurrencyEnabled(boolean adaptiveConcurrencyEnabled) {
            this.adaptiveConcurrencyEnabled = adaptiveConcurrencyEnabled;
        }
        public int getPerEndpointInitialConcurrency() { return perEndpointInitialConcurrency; }
        public void setPerEndpointInitialConcurrency(int perEndpointInitialConcurrency) {
            this.perEndpointInitialConcurrency = perEndpointInitialConcurrency;
        }
        public int getPerEndpointMinConcurrency() { return perEndpointMinConcurrency; }
        public void setPerEndpointMinConcurrency(int perEndpointMinConcurrency) {
            this.perEndpointMinConcurrency = perEndpointMinConcurrency;
        }
        public int getPerEndpointMaxConcurrency() { return perEndpointMaxConcurrency; }
        public void setPerEndpointMaxConcurrency(int perEndpointMaxConcurrency) {
            this.perEndpointMaxConcurrency = perEndpointMaxConcurrency;
        }
        public double getVegasRttEwmaAlpha() { return vegasRttEwmaAlpha; }
        public void setVegasRttEwmaAlpha(double vegasRttEwmaAlpha) {
            this.vegasRttEwmaAlpha = vegasRttEwmaAlpha;
        }
    }

    public static class Aws {
        private String region = "us-east-1";
        private String endpointOverride = "";
        @Valid @NotNull
        private Sqs sqs = new Sqs();

        public String getRegion() { return region; }
        public void setRegion(String region) { this.region = region; }
        public String getEndpointOverride() { return endpointOverride; }
        public void setEndpointOverride(String endpointOverride) { this.endpointOverride = endpointOverride; }
        public Sqs getSqs() { return sqs; }
        public void setSqs(Sqs sqs) { this.sqs = sqs != null ? sqs : new Sqs(); }

        public static class Sqs {
            private String queueUrl = "";
            private String dlqUrl = "";
            private boolean fairQueueEnabled = false;

            public String getQueueUrl() { return queueUrl; }
            public void setQueueUrl(String queueUrl) { this.queueUrl = queueUrl; }
            public String getDlqUrl() { return dlqUrl; }
            public void setDlqUrl(String dlqUrl) { this.dlqUrl = dlqUrl; }
            public boolean isFairQueueEnabled() { return fairQueueEnabled; }
            public void setFairQueueEnabled(boolean fairQueueEnabled) { this.fairQueueEnabled = fairQueueEnabled; }
        }
    }

    public static class Security {
        private boolean allowPrivateTargets = false;
        private String encryptionKey = DEFAULT_DEV_ENCRYPTION_KEY;
        @Min(1)
        private int apiRequestsPerSecond = 100;
        @Min(1)
        private int apiBurstCapacity = 200;
        private Map<String, String> apiKeys = new HashMap<>();

        public boolean isAllowPrivateTargets() { return allowPrivateTargets; }
        public void setAllowPrivateTargets(boolean allowPrivateTargets) { this.allowPrivateTargets = allowPrivateTargets; }
        public String getEncryptionKey() { return encryptionKey; }
        public void setEncryptionKey(String encryptionKey) { this.encryptionKey = encryptionKey; }
        public int getApiRequestsPerSecond() { return apiRequestsPerSecond; }
        public void setApiRequestsPerSecond(int apiRequestsPerSecond) { this.apiRequestsPerSecond = apiRequestsPerSecond; }
        public int getApiBurstCapacity() { return apiBurstCapacity; }
        public void setApiBurstCapacity(int apiBurstCapacity) { this.apiBurstCapacity = apiBurstCapacity; }
        public Map<String, String> getApiKeys() { return apiKeys; }
        public void setApiKeys(Map<String, String> apiKeys) { this.apiKeys = apiKeys != null ? apiKeys : new HashMap<>(); }
    }

    public static class Redis {
        @Min(1)
        private int rateLimitLeaseBatchSize = 1;
        @Min(1)
        private int fallbackRateDivisor = 2;

        public int getRateLimitLeaseBatchSize() { return rateLimitLeaseBatchSize; }
        public void setRateLimitLeaseBatchSize(int rateLimitLeaseBatchSize) {
            this.rateLimitLeaseBatchSize = rateLimitLeaseBatchSize;
        }
        public int getFallbackRateDivisor() { return fallbackRateDivisor; }
        public void setFallbackRateDivisor(int fallbackRateDivisor) {
            this.fallbackRateDivisor = fallbackRateDivisor;
        }
    }

    public static class Reconciler {
        @Min(1)
        private long staleAfterSeconds = 300;
        @Min(1)
        private int batchSize = 100;

        public long getStaleAfterSeconds() { return staleAfterSeconds; }
        public void setStaleAfterSeconds(long staleAfterSeconds) { this.staleAfterSeconds = staleAfterSeconds; }
        public int getBatchSize() { return batchSize; }
        public void setBatchSize(int batchSize) { this.batchSize = batchSize; }
    }
}
