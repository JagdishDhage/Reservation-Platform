package com.reservationplatform.reservation.messaging;

import java.util.UUID;

/**
 * Event types and payloads this service sends or reads. Each service keeps its OWN copy of the
 * payload records it needs (no shared event classes in common), so a payload change in one
 * service does not force every other service to rebuild.
 */
public final class Events {

    // Sent on reservation.events: requests and commands from the orchestrator, and final facts.
    public static final String RESERVATION_REQUESTED = "ReservationRequested";
    public static final String PAYMENT_REQUESTED = "PaymentRequested";
    /** A command, not a fact: "give this reservation's seat back" (compensation). */
    public static final String RELEASE_SLOT = "ReleaseSlot";
    public static final String RESERVATION_CONFIRMED = "ReservationConfirmed";
    public static final String RESERVATION_CANCELLED = "ReservationCancelled";

    // Read from inventory.events.
    public static final String SLOT_HELD = "SlotHeld";
    public static final String SLOT_REJECTED = "SlotRejected";
    public static final String SLOT_RELEASED = "SlotReleased";

    // Read from payment.events.
    public static final String PAYMENT_SUCCEEDED = "PaymentSucceeded";
    public static final String PAYMENT_FAILED = "PaymentFailed";

    private Events() {
    }

    /** Sent to inventory: "please hold a seat on this slot for this reservation". */
    public record ReservationRequested(UUID reservationId, UUID slotId, UUID userId, long amountCents) {
    }

    /** Sent to payment once the seat is held. */
    public record PaymentRequested(UUID reservationId, long amountCents) {
    }

    /** Sent to inventory after a failed payment. */
    public record ReleaseSlot(UUID reservationId, UUID slotId) {
    }

    /**
     * Parked on reservation.events.dlq when compensation gave up. Same type ("ReleaseSlot") and the
     * same first fields as the command, so replaying it means sending it back to reservation.events.
     */
    public record ParkedReleaseSlot(UUID reservationId, UUID slotId, int attempts, String reason) {
    }

    /** Final fact: paid and confirmed. Inventory makes the hold permanent; notifications (Phase 4+) read it. */
    public record ReservationConfirmed(UUID reservationId, UUID slotId, UUID userId) {
    }

    /** Final fact for every unhappy ending. @param reason the final status (REJECTED_NO_SLOT, CANCELLED, EXPIRED). */
    public record ReservationCancelled(UUID reservationId, UUID slotId, UUID userId, String reason) {
    }
}
