package com.reservationplatform.notification.messaging;

import java.util.UUID;

/** The final reservation events (published by reservation-service) that trigger an email. */
public final class Events {

    public static final String RESERVATION_CONFIRMED = "ReservationConfirmed";
    public static final String RESERVATION_CANCELLED = "ReservationCancelled";

    private Events() {
    }

    public record ReservationConfirmed(UUID reservationId, UUID slotId, UUID userId) {
    }

    public record ReservationCancelled(UUID reservationId, UUID slotId, UUID userId, String reason) {
    }
}
