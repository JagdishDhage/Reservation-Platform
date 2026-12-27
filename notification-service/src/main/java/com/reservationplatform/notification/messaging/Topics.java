package com.reservationplatform.notification.messaging;

/**
 * The one topic this service reads. reservation-service writes it, but every service that uses it
 * declares it (same name, same partitions, so whoever starts first creates it). Without this, a
 * consumer that starts first makes the broker auto-create the topic with ONE partition; it then
 * only ever reads partition 0 until its metadata refreshes, and misses most events.
 */
public final class Topics {

    public static final String RESERVATION_EVENTS = "reservation.events";

    static final int PARTITIONS = 3;

    private Topics() {
    }
}
