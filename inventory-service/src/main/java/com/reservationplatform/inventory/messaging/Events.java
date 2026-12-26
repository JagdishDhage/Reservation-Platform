package com.reservationplatform.inventory.messaging;

import java.util.UUID;

/** Event types and payloads inventory reads or sends (its own copy; see reservation-service). */
public final class Events {

    public static final String RESERVATION_REQUESTED = "ReservationRequested";
    public static final String SLOT_HELD = "SlotHeld";
    public static final String SLOT_REJECTED = "SlotRejected";

    private Events() {
    }

    /** Read: only the fields inventory needs. Unknown fields are ignored by the codec. */
    public record ReservationRequested(UUID reservationId, UUID slotId) {
    }

    public record SlotHeld(UUID reservationId, UUID slotId) {
    }

    /** @param reason NO_SLOT (sold out) or SLOT_NOT_FOUND. */
    public record SlotRejected(UUID reservationId, UUID slotId, String reason) {
    }
}
