package com.reservationplatform.reservation.reservation;

import java.util.UUID;

/** A reservation as the API returns it. Also the response stored for an Idempotency-Key. */
public record ReservationView(UUID id, UUID userId, UUID slotId, long amountCents, ReservationStatus status) {
}
