package com.reservationplatform.reservation.saga;

import java.util.UUID;

import com.reservationplatform.reservation.reservation.ReservationStatus;

/** A requested move that the state machine does not allow (e.g. replaying a CONFIRMED reservation). */
public class IllegalTransitionException extends RuntimeException {

    public IllegalTransitionException(UUID reservationId, ReservationStatus from, SagaTrigger trigger) {
        super("Reservation " + reservationId + " is " + from + "; " + trigger + " is not allowed from there");
    }
}
