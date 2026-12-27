package com.reservationplatform.reservation.availability;

import java.util.UUID;

/**
 * Reservation's pre-check before accepting a request: "does this slot still have seats?"
 * Answered by inventory over HTTP, the one synchronous call between two services.
 *
 * <p>Only a hint. The authoritative check is inventory's conditional UPDATE when the
 * ReservationRequested event arrives. So when the hint is not available, accepting the request
 * is safe: the saga still rejects it later if there is no seat (ADR 0008).
 */
public interface SlotAvailability {

    Answer check(UUID slotId);

    enum Answer {
        /** Inventory says seats are left: accept. */
        HAS_SEATS,
        /** Inventory says the slot is sold out: refuse at once (409), no saga needed. */
        FULL,
        /** No answer (slow, down, unknown slot, breaker open): accept, the async hold decides. */
        UNKNOWN
    }
}
