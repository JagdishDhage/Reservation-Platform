-- Phase 3: the full saga state machine, and the bookkeeping for retrying compensation.
ALTER TABLE reservation DROP CONSTRAINT reservation_status_check;
ALTER TABLE reservation ADD CONSTRAINT reservation_status_check CHECK (status IN (
    'PENDING', 'SLOT_HELD', 'CONFIRMED',
    'REJECTED_NO_SLOT', 'PAYMENT_FAILED', 'CANCELLED', 'COMPENSATION_FAILED', 'EXPIRED'));

-- How many times ReleaseSlot was sent for this reservation, and when to send it again if no
-- SlotReleased came back. NULL next_compensation_at = nothing scheduled.
ALTER TABLE reservation ADD COLUMN compensation_attempts INT NOT NULL DEFAULT 0 CHECK (compensation_attempts >= 0);
ALTER TABLE reservation ADD COLUMN next_compensation_at TIMESTAMPTZ;

-- The retrier asks "which PAYMENT_FAILED reservations are due". Only those rows are indexed.
CREATE INDEX reservation_compensation_due_idx ON reservation (next_compensation_at)
    WHERE status = 'PAYMENT_FAILED';
