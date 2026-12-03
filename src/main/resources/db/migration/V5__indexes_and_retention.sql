CREATE INDEX IF NOT EXISTS idx_webhook_events_endpoint_id ON webhook_events(endpoint_id);
CREATE INDEX IF NOT EXISTS idx_webhook_outbox_event_id ON webhook_outbox(event_id);
CREATE INDEX IF NOT EXISTS idx_webhook_outbox_status_created ON webhook_outbox(status, created_at);
CREATE INDEX IF NOT EXISTS idx_webhook_idempotency_expires_at ON webhook_idempotency(expires_at);
