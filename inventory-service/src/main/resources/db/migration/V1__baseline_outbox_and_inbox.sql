-- Transactional outbox (CLAUDE.md hard rule 2: no dual writes).
-- A business change and its event row are written in ONE local transaction. A separate
-- publisher (Phase 2) reads unpublished rows with FOR UPDATE SKIP LOCKED, sends them to
-- Redpanda, then sets published_at. So: if the business change committed, the event
-- WILL be sent, at least once.
CREATE TABLE outbox (
    -- Same value as the envelope's eventId, so a duplicate send carries the same id and
    -- the consumer's processed_message table can drop it.
    id             UUID         PRIMARY KEY,
    -- reservationId. Used as the Kafka record key, so one reservation's events keep order.
    aggregate_id   UUID         NOT NULL,
    topic          TEXT         NOT NULL,
    event_type     TEXT         NOT NULL,
    -- The full serialized EventEnvelope, exactly as it will go on the wire.
    envelope       JSONB        NOT NULL,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    -- NULL = not yet published. Set only after the broker acknowledges the send.
    published_at   TIMESTAMPTZ,
    -- How often publishing failed, and the last error. Lets us alert on stuck rows.
    attempts       INT          NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_error     TEXT
);

-- Partial index: the publisher only ever scans unpublished rows, oldest first. Published
-- rows (the vast majority over time) are not in this index, so it stays small.
CREATE INDEX outbox_unpublished_idx ON outbox (created_at) WHERE published_at IS NULL;
-- Inbox for idempotent consumers (CLAUDE.md hard rule 3).
-- A consumer inserts the eventId here in the SAME transaction as the business effect.
-- A redelivered event hits the primary key, so the effect is skipped. Result: delivery
-- is at-least-once, but the effect happens exactly once.
CREATE TABLE processed_message (
    event_id      UUID         PRIMARY KEY,
    event_type    TEXT         NOT NULL,
    processed_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);
