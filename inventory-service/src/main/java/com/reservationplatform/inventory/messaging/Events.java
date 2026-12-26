package com.reservationplatform.inventory.messaging;

import java.util.UUID;

/** Event types and payloads inventory reads or sends (its own copy; see reservation-service). */
public final class Events {

    // Read from reservation.events (sent by the saga orchestrator, reservation-service).
    public static final String RESERVATION_REQUESTED = "ReservationRequested";
    /** A command, not a fact: "give this reservation's seat back" (compensation). */
    public static final String RELEASE_SLOT = "ReleaseSlot";
    public static final String RESERVATION_CONFIRMED = "ReservationConfirmed";

    // Sent on inventory.events.
    public static final String SLOT_HELD = "SlotHeld";
    public static final String SLOT_REJECTED = "SlotRejected";
    public static final String SLOT_RELEASED = "SlotReleased";

    /** Why a seat was given back. */
    public static final String REASON_COMPENSATION = "COMPENSATION";
    public static final String REASON_EXPIRED = "EXPIRED";

    private Events() {
    }

    /** Read: only the fields inventory needs. Unknown fields are ignored by the codec. */
    public record ReservationRequested(UUID reservationId, UUID slotId) {
    }

    public record ReleaseSlot(UUID reservationId, UUID slotId) {
    }

    public record ReservationConfirmed(UUID reservationId, UUID slotId) {
    }

    public record SlotHeld(UUID reservationId, UUID slotId) {
    }

    /** @param reason NO_SLOT (sold out) or SLOT_NOT_FOUND. */
    public record SlotRejected(UUID reservationId, UUID slotId, String reason) {
    }

    /**
     * @param reason   COMPENSATION (asked by ReleaseSlot) or EXPIRED (the expiry job).
     * @param released true if this event gave a seat back; false if there was nothing to release
     *                 (already released, or never held). Either way the reservation holds no seat.
     */
    public record SlotReleased(UUID reservationId, UUID slotId, String reason, boolean released) {
    }
}
