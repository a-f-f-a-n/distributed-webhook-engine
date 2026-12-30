CREATE INDEX IF NOT EXISTS idx_outbox_pending_claim
    ON webhook_outbox (id) INCLUDE (available_at, locked_until)
    WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_webhook_endpoints_tenant_id
    ON webhook_endpoints (tenant_id);
