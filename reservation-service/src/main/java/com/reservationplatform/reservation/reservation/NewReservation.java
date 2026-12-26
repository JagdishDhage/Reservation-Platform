package com.reservationplatform.reservation.reservation;

import java.util.UUID;

/**
 * @param idempotencyKey the client's Idempotency-Key, or null when the naive double-submit
 *        demo ignores it.
 */
public record NewReservation(UUID userId, UUID slotId, long amountCents, String idempotencyKey) {

    public NewReservation withoutIdempotencyKey() {
        return new NewReservation(userId, slotId, amountCents, null);
    }
}
