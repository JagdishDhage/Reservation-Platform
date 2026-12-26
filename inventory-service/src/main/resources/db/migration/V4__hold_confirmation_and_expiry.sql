-- Phase 3: a hold can now be CONFIRMED (the reservation was paid), and unpaid holds expire.
--
-- Why a third status: the hold-expiry job releases HELD rows past expires_at. A paid
-- reservation's hold must never be released by it, so confirmation moves the row out of HELD.
-- A seat is taken by every hold that is HELD or CONFIRMED; RELEASED gave it back.
ALTER TABLE slot_hold DROP CONSTRAINT slot_hold_status_check;
ALTER TABLE slot_hold ADD CONSTRAINT slot_hold_status_check
    CHECK (status IN ('HELD', 'CONFIRMED', 'RELEASED'));

-- The expiry job asks "which HELD holds are past expires_at, oldest first". Only HELD rows are
-- in this index, so it stays small however many confirmed or released holds pile up.
CREATE INDEX slot_hold_expiry_idx ON slot_hold (expires_at) WHERE status = 'HELD';
