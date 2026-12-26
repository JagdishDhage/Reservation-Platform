package com.reservationplatform.reservation.reservation;

/**
 * Reservation state machine (CLAUDE.md). Implemented so far:
 * {@code PENDING -> SLOT_HELD} and {@code PENDING -> REJECTED_NO_SLOT}.
 * Payment statuses arrive in Phase 3.
 */
public enum ReservationStatus {
    /** Accepted; inventory has not answered yet. */
    PENDING,
    /** Inventory holds a seat for this reservation. */
    SLOT_HELD,
    /** Inventory had no seat (or no such slot). Final. */
    REJECTED_NO_SLOT
}
