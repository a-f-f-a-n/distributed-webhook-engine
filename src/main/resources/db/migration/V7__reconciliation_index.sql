CREATE INDEX IF NOT EXISTS idx_webhook_events_reconcile_due
    ON webhook_events (COALESCE(next_attempt_at, generation_started_at, created_at))
    WHERE status IN ('PENDING', 'RETRY_SCHEDULED');
