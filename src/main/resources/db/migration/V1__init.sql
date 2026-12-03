CREATE TABLE IF NOT EXISTS webhook_endpoints (
    id                      VARCHAR(64) PRIMARY KEY,
    tenant_id               VARCHAR(64) NOT NULL,
    target_url              TEXT NOT NULL,
    signing_secret          TEXT NOT NULL,
    enabled                 BOOLEAN NOT NULL DEFAULT TRUE,
    max_requests_per_second INT NOT NULL,
    burst_capacity          INT NOT NULL,
    created_at              TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS webhook_events (
    event_id          VARCHAR(64) PRIMARY KEY,
    endpoint_id       VARCHAR(64) NOT NULL REFERENCES webhook_endpoints(id),
    event_type        VARCHAR(128) NOT NULL,
    payload           TEXT NOT NULL,
    headers_json      TEXT NOT NULL,
    attempt_count     INT NOT NULL,
    replay_generation INT NOT NULL DEFAULT 0,
    version           BIGINT NOT NULL DEFAULT 0,
    status            VARCHAR(32) NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL,
    next_attempt_at   TIMESTAMPTZ NULL,
    last_error        TEXT NULL
);

CREATE INDEX IF NOT EXISTS idx_webhook_events_status ON webhook_events(status);

CREATE TABLE IF NOT EXISTS webhook_delivery_attempts (
    id                BIGSERIAL PRIMARY KEY,
    event_id          VARCHAR(64) NOT NULL REFERENCES webhook_events(event_id),
    replay_generation INT NOT NULL DEFAULT 0,
    attempt_number    INT NOT NULL,
    http_status_code  INT NOT NULL,
    success           BOOLEAN NOT NULL,
    error_message     TEXT NULL,
    latency_ms        BIGINT NOT NULL,
    attempted_at      TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_attempts_event_id ON webhook_delivery_attempts(event_id);

CREATE TABLE IF NOT EXISTS webhook_idempotency (
    tenant_id           VARCHAR(64) NOT NULL,
    idempotency_key     VARCHAR(128) NOT NULL,
    request_fingerprint VARCHAR(64) NOT NULL,
    event_id            VARCHAR(64) NOT NULL,
    expires_at          TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS webhook_outbox (
    id           BIGSERIAL PRIMARY KEY,
    event_id     VARCHAR(64) NOT NULL,
    destination  VARCHAR(16) NOT NULL,
    delay_seconds INT NOT NULL DEFAULT 0,
    payload_json TEXT NOT NULL,
    status       VARCHAR(16) NOT NULL,
    attempts     INT NOT NULL DEFAULT 0,
    available_at TIMESTAMPTZ NOT NULL,
    locked_until TIMESTAMPTZ NULL,
    created_at   TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending ON webhook_outbox(status, available_at);
