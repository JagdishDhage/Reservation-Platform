-- Phase 3: one payment per reservation, owned by payment-service.
CREATE TABLE payment (
    id              UUID         PRIMARY KEY,
    -- UNIQUE: a reservation can be charged at most once. Even if PaymentRequested arrives twice
    -- with two different eventIds (so the inbox cannot catch it), the second insert fails here.
    reservation_id  UUID         NOT NULL UNIQUE,
    status          TEXT         NOT NULL CHECK (status IN ('SUCCEEDED', 'FAILED')),
    -- Money as an integer number of cents: no floating-point rounding errors.
    amount_cents    BIGINT       NOT NULL CHECK (amount_cents > 0),
    -- The provider's id for the charge (NULL when the provider declined).
    provider_ref    TEXT,
    failure_reason  TEXT,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT payment_ref_matches_status CHECK (
        (status = 'SUCCEEDED' AND provider_ref IS NOT NULL) OR (status = 'FAILED' AND failure_reason IS NOT NULL))
);
