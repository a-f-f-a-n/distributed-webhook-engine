ALTER TABLE webhook_events
    ADD COLUMN IF NOT EXISTS generation_started_at TIMESTAMPTZ NULL;
