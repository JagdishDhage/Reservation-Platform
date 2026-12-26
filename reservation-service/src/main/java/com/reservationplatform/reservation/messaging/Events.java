package com.reservationplatform.reservation.messaging;

import java.util.UUID;

/**
 * Event types and payloads this service sends or reads. Each service keeps its OWN copy of the
 * payload records it needs (no shared event classes in common), so a payload change in one
 * service does not force every other service to rebuild.
 */
public final class Events {

    public static final String RESERVATION_REQUESTED = "ReservationRequested";
    public static final String SLOT_HELD = "SlotHeld";
    public static final String SLOT_REJECTED = "SlotRejected";

    private Events() {
    }

    /** Sent to inventory: "please hold a seat on this slot for this reservation". */
    public record ReservationRequested(UUID reservationId, UUID slotId, UUID userId, long amountCents) {
    }
}
