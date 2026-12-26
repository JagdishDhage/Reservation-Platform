package com.reservationplatform.reservation.reservation;

/**
 * Thrown by a failpoint to model the process dying at that exact line. Used only by the
 * failure-mode demos and tests; production code never throws it.
 */
public class SimulatedCrashException extends RuntimeException {

    public SimulatedCrashException(String where) {
        super("Simulated crash at " + where);
    }
}
