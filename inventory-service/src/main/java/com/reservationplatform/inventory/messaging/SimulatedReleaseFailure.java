package com.reservationplatform.inventory.messaging;

/** Thrown by the release chaos switch ({@code inventory.chaos.release-fail-rate}) to fake an outage. */
public class SimulatedReleaseFailure extends RuntimeException {

    public SimulatedReleaseFailure(String message) {
        super(message);
    }
}
