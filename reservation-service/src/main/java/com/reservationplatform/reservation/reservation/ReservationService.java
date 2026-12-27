package com.reservationplatform.reservation.reservation;

import java.util.UUID;

import com.reservationplatform.reservation.availability.SlotAvailability;
import com.reservationplatform.reservation.idempotency.IdempotencyGuard;

/** Entry point for creating and reading reservations. */
public class ReservationService {

    private final ReservationCreator creator;
    private final IdempotencyGuard idempotency;
    private final ReservationRepository reservations;
    private final SlotAvailability availability;

    public ReservationService(ReservationCreator creator, IdempotencyGuard idempotency,
                              ReservationRepository reservations, SlotAvailability availability) {
        this.creator = creator;
        this.idempotency = idempotency;
        this.reservations = reservations;
        this.availability = availability;
    }

    /**
     * Phase 5 pre-check: refuse at once if inventory says the slot is sold out. Runs inside the
     * idempotency guard, so a retry of an accepted request returns the stored answer without
     * asking inventory again. Anything but a clear "sold out" lets the request through.
     */
    private void requireNotSoldOut(NewReservation reservation) {
        if (availability.check(reservation.slotId()) == SlotAvailability.Answer.FULL) {
            throw new SlotSoldOutException(reservation.slotId());
        }
    }

    public static class SlotSoldOutException extends RuntimeException {
        public SlotSoldOutException(UUID slotId) {
            super("Slot " + slotId + " is sold out");
        }
    }

    /** FIXED: the same key always returns the same single reservation. */
    public ReservationView createIdempotently(String idempotencyKey, NewReservation reservation) {
        return idempotency.execute(idempotencyKey, () -> {
            requireNotSoldOut(reservation);
            return creator.create(reservation);
        });
    }

    /**
     * NAIVE (failure mode 2): every call creates a new reservation, key or not. Used when
     * {@code demo.naive.double-submit=true}. A client retry after a timeout books twice.
     */
    public ReservationView createWithoutIdempotencyCheck(NewReservation reservation) {
        requireNotSoldOut(reservation);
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
