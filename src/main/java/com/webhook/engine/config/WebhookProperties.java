package com.webhook.engine.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "webhook")
public class WebhookProperties {

    private Engine engine = new Engine();
    private Aws aws = new Aws();
    private Postgres postgres = new Postgres();

    public Engine getEngine() { return engine; }
    public void setEngine(Engine engine) { this.engine = engine; }
    public Aws getAws() { return aws; }
    public void setAws(Aws aws) { this.aws = aws; }
    public Postgres getPostgres() { return postgres; }
    public void setPostgres(Postgres postgres) { this.postgres = postgres; }

    public static class Engine {
        private int maxAttempts = 5;
        private long baseBackoffMs = 500;
        private long maxBackoffMs = 60_000;
        private double backoffMultiplier = 2.0;
        private int circuitBreakerFailureThreshold = 5;
        private long circuitBreakerOpenDurationMs = 30_000;
        private int circuitBreakerHalfOpenSuccessThreshold = 2;
        private long httpConnectTimeoutMs = 3_000;
        private long httpRequestTimeoutMs = 5_000;
        private long pollIntervalMs = 200;

        public int getMaxAttempts() { return maxAttempts; }
        public void setMaxAttempts(int maxAttempts) { this.maxAttempts = maxAttempts; }
        public long getBaseBackoffMs() { return baseBackoffMs; }
        public void setBaseBackoffMs(long baseBackoffMs) { this.baseBackoffMs = baseBackoffMs; }
        public long getMaxBackoffMs() { return maxBackoffMs; }
        public void setMaxBackoffMs(long maxBackoffMs) { this.maxBackoffMs = maxBackoffMs; }
        public double getBackoffMultiplier() { return backoffMultiplier; }
        public void setBackoffMultiplier(double backoffMultiplier) { this.backoffMultiplier = backoffMultiplier; }
        public int getCircuitBreakerFailureThreshold() { return circuitBreakerFailureThreshold; }
        public void setCircuitBreakerFailureThreshold(int v) { this.circuitBreakerFailureThreshold = v; }
        public long getCircuitBreakerOpenDurationMs() { return circuitBreakerOpenDurationMs; }
        public void setCircuitBreakerOpenDurationMs(long v) { this.circuitBreakerOpenDurationMs = v; }
        public int getCircuitBreakerHalfOpenSuccessThreshold() { return circuitBreakerHalfOpenSuccessThreshold; }
        public void setCircuitBreakerHalfOpenSuccessThreshold(int v) { this.circuitBreakerHalfOpenSuccessThreshold = v; }
        public long getHttpConnectTimeoutMs() { return httpConnectTimeoutMs; }
        public void setHttpConnectTimeoutMs(long v) { this.httpConnectTimeoutMs = v; }
        public long getHttpRequestTimeoutMs() { return httpRequestTimeoutMs; }
        public void setHttpRequestTimeoutMs(long v) { this.httpRequestTimeoutMs = v; }
        public long getPollIntervalMs() { return pollIntervalMs; }
        public void setPollIntervalMs(long v) { this.pollIntervalMs = v; }
    }

    public static class Aws {
        private boolean enabled = false;
        private String region = "us-east-1";
        private String endpointOverride = "";
        private Sqs sqs = new Sqs();
        private DynamoDb dynamodb = new DynamoDb();

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
        public String getRegion() { return region; }
        public void setRegion(String region) { this.region = region; }
        public String getEndpointOverride() { return endpointOverride; }
        public void setEndpointOverride(String endpointOverride) { this.endpointOverride = endpointOverride; }
        public Sqs getSqs() { return sqs; }
        public void setSqs(Sqs sqs) { this.sqs = sqs; }
        public DynamoDb getDynamodb() { return dynamodb; }
        public void setDynamodb(DynamoDb dynamodb) { this.dynamodb = dynamodb; }

        public static class Sqs {
            private String queueUrl = "";
            private String dlqUrl = "";

            public String getQueueUrl() { return queueUrl; }
            public void setQueueUrl(String queueUrl) { this.queueUrl = queueUrl; }
            public String getDlqUrl() { return dlqUrl; }
            public void setDlqUrl(String dlqUrl) { this.dlqUrl = dlqUrl; }
        }

        public static class DynamoDb {
            private String endpointsTable = "webhook_endpoints";
            private String eventsTable = "webhook_events";
            private String attemptsTable = "webhook_delivery_attempts";
            private String idempotencyTable = "webhook_idempotency";

            public String getEndpointsTable() { return endpointsTable; }
            public void setEndpointsTable(String endpointsTable) { this.endpointsTable = endpointsTable; }
            public String getEventsTable() { return eventsTable; }
            public void setEventsTable(String eventsTable) { this.eventsTable = eventsTable; }
            public String getAttemptsTable() { return attemptsTable; }
            public void setAttemptsTable(String attemptsTable) { this.attemptsTable = attemptsTable; }
            public String getIdempotencyTable() { return idempotencyTable; }
            public void setIdempotencyTable(String idempotencyTable) { this.idempotencyTable = idempotencyTable; }
        }
    }

    public static class Postgres {
        private boolean enabled = false;

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
    }
}
