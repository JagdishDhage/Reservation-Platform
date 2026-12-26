package com.reservationplatform.reservation.reservation;

import java.util.UUID;

import com.reservationplatform.reservation.idempotency.IdempotencyGuard;

/** Entry point for creating and reading reservations. */
public class ReservationService {

    private final ReservationCreator creator;
    private final IdempotencyGuard idempotency;
    private final ReservationRepository reservations;

    public ReservationService(ReservationCreator creator, IdempotencyGuard idempotency,
                              ReservationRepository reservations) {
        this.creator = creator;
        this.idempotency = idempotency;
        this.reservations = reservations;
    }

    /** FIXED: the same key always returns the same single reservation. */
    public ReservationView createIdempotently(String idempotencyKey, NewReservation reservation) {
        return idempotency.execute(idempotencyKey, () -> creator.create(reservation));
    }

    /**
     * NAIVE (failure mode 2): every call creates a new reservation, key or not. Used when
     * {@code demo.naive.double-submit=true}. A client retry after a timeout books twice.
     */
    public ReservationView createWithoutIdempotencyCheck(NewReservation reservation) {
        return creator.create(reservation.withoutIdempotencyKey());
    }

    public ReservationView get(UUID id) {
        return reservations.findById(id).orElseThrow(() -> new ReservationNotFoundException(id));
    }

    public static class ReservationNotFoundException extends RuntimeException {
        public ReservationNotFoundException(UUID id) {
            super("Reservation " + id + " not found");
        }
    }
}
