-- Phase 2: the reservation, owned by reservation-service (the saga orchestrator).
CREATE TABLE reservation (
    id               UUID         PRIMARY KEY,
    user_id          UUID         NOT NULL,
    slot_id          UUID         NOT NULL,
    -- Money as an integer number of cents: no floating-point rounding errors.
    amount_cents     BIGINT       NOT NULL CHECK (amount_cents > 0),
    -- Only the statuses implemented so far. Phase 3 widens this with a new migration
    -- (CONFIRMED, PAYMENT_FAILED, CANCELLED, COMPENSATION_FAILED, EXPIRED).
    status           TEXT         NOT NULL CHECK (status IN ('PENDING', 'SLOT_HELD', 'REJECTED_NO_SLOT')),
    -- The client's Idempotency-Key. UNIQUE is the durable backstop for double submits: even if
    -- Redis forgets the key (restart, eviction, outage), a second insert with the same key
    -- fails here. Nullable only for the naive double-submit demo, which ignores the key.
    idempotency_key  TEXT         UNIQUE,
    version          BIGINT       NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ  NOT NULL DEFAULT now()
);
