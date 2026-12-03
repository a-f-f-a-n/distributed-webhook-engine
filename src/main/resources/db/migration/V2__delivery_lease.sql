ALTER TABLE webhook_events
    ADD COLUMN IF NOT EXISTS delivery_lease_until TIMESTAMPTZ NULL;
