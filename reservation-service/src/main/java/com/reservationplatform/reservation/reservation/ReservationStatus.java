package com.reservationplatform.reservation.reservation;

/**
 * Reservation status (CLAUDE.md): {@code PENDING -> SLOT_HELD -> CONFIRMED}, with failures
 * {@code REJECTED_NO_SLOT}, {@code PAYMENT_FAILED -> CANCELLED}, {@code COMPENSATION_FAILED} and
 * {@code EXPIRED}. Which moves are allowed lives in ONE place:
 * {@link com.reservationplatform.reservation.saga.ReservationStateMachine}.
 */
public enum ReservationStatus {
    /** Accepted; inventory has not answered yet. */
    PENDING(false),
    /** Inventory holds a seat; payment was requested. */
    SLOT_HELD(false),
    /** Paid, seat confirmed. The happy end. */
    CONFIRMED(true),
    /** Inventory had no seat (or no such slot). */
    REJECTED_NO_SLOT(true),
    /** Payment declined; the seat is being given back (compensation in progress). */
    PAYMENT_FAILED(false),
    /** Payment declined and the seat was given back. */
    CANCELLED(true),
    /**
     * Payment declined and giving the seat back kept failing. Terminal for the saga, but it needs a
     * human: replay the compensation (POST /reservations/{id}/compensation/replay). Until then the
     * hold-expiry job in inventory is the safety net for the seat.
     */
    COMPENSATION_FAILED(true),
    /** The hold timed out before payment finished; inventory gave the seat back. */
    EXPIRED(true);

    private final boolean terminal;

    ReservationStatus(boolean terminal) {
        this.terminal = terminal;
    }

    /** True when the saga has nothing left to do on its own. */
    public boolean isTerminal() {
        return terminal;
    }
}
