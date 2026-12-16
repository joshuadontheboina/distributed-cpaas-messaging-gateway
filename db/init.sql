CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE TABLE IF NOT EXISTS messages (
 id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
 idempotency_key VARCHAR(128) NOT NULL UNIQUE,
 channel VARCHAR(16) NOT NULL CHECK (channel IN ('sms','email')),
 recipient VARCHAR(320) NOT NULL,
 subject VARCHAR(255),
 body TEXT NOT NULL,
 status VARCHAR(24) NOT NULL DEFAULT 'queued' CHECK (status IN ('queued','processing','retrying','sent','failed','dead_letter','delivered')),
 attempts INTEGER NOT NULL DEFAULT 0,
 max_attempts INTEGER NOT NULL DEFAULT 3,
 provider_message_id VARCHAR(128),
 last_error TEXT,
 created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
 updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_messages_status_created ON messages(status, created_at DESC);
CREATE TABLE IF NOT EXISTS delivery_events (
 id BIGSERIAL PRIMARY KEY,
 message_id UUID NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
 event_type VARCHAR(32) NOT NULL,
 detail TEXT,
 created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_delivery_events_message ON delivery_events(message_id, created_at);
CREATE TABLE IF NOT EXISTS outbox (
 id BIGSERIAL PRIMARY KEY,
 message_id UUID NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
 published_at TIMESTAMPTZ,
 created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_outbox_unpublished ON outbox(id) WHERE published_at IS NULL;
