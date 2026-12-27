-- Phase 6: the notifications this service "sent" (logged). One row per final reservation event.
-- The inbox (processed_message) makes a redelivered event a no-op, so a customer never gets the
-- same email twice; this table is the record of what was sent.
CREATE TABLE notification (
    id              UUID         PRIMARY KEY,
    event_id        UUID         NOT NULL UNIQUE,
    reservation_id  UUID         NOT NULL,
    user_id         UUID         NOT NULL,
    type            TEXT         NOT NULL CHECK (type IN ('RESERVATION_CONFIRMED', 'RESERVATION_CANCELLED')),
    status          TEXT         NOT NULL CHECK (status IN ('SENT')),
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE INDEX notification_reservation_idx ON notification (reservation_id);
