-- Phase 1: capacity truth for the whole system.

CREATE TABLE slot (
    id          UUID         PRIMARY KEY,
    capacity    INT          NOT NULL CHECK (capacity > 0),
    -- Seats not yet held. The ONLY thing that decides whether a hold succeeds.
    -- Note: CHECK (available >= 0) does NOT stop the naive overselling bug. The naive code
    -- writes an absolute value it computed in Java ("SET available = 0"), so every racing
    -- request writes 0, the constraint is never violated, and the oversell is invisible here.
    -- It only shows up as more slot_hold rows than capacity.
    available   INT          NOT NULL CHECK (available >= 0),
    -- Bumped on every change. Not used for the fix (the conditional UPDATE needs no version
    -- check), but it makes "how many writes hit this row" visible when debugging.
    version     BIGINT       NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT slot_available_within_capacity CHECK (available <= capacity)
);

-- One row per reservation that holds (or held) a seat.
CREATE TABLE slot_hold (
    -- Primary key on reservation_id: a reservation can hold at most once. A retried or
    -- duplicated hold request hits this key and becomes a no-op instead of a second seat.
    reservation_id  UUID         PRIMARY KEY,
    slot_id         UUID         NOT NULL REFERENCES slot (id),
    status          TEXT         NOT NULL CHECK (status IN ('HELD', 'RELEASED')),
    -- When an unpaid hold stops counting. The expiry job that enforces it is Phase 3.
    expires_at      TIMESTAMPTZ  NOT NULL,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT now()
);

-- Supports "how many active holds does this slot have" (GET /slots/{id}, invariant checks)
-- and the foreign key lookup from slot_hold to slot.
CREATE INDEX slot_hold_slot_id_status_idx ON slot_hold (slot_id, status);
