-- Notification is a pure consumer: it never publishes events, so it has no outbox table.

-- Inbox for idempotent consumers (CLAUDE.md hard rule 3).
-- A consumer inserts the eventId here in the SAME transaction as the business effect.
-- A redelivered event hits the primary key, so the effect is skipped. Result: delivery
-- is at-least-once, but the effect happens exactly once.
CREATE TABLE processed_message (
    event_id      UUID         PRIMARY KEY,
    event_type    TEXT         NOT NULL,
    processed_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);
