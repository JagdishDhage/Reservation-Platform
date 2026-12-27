package com.reservationplatform.common.tracing;

import java.util.UUID;

import org.slf4j.MDC;

/**
 * Names of the fields every log line about a reservation carries (MDC). {@code traceId} and
 * {@code spanId} are set by Micrometer Tracing; {@code reservationId} is set by our code wherever a
 * reservation is being handled (listeners, outbox publisher, reservation endpoints).
 */
public final class LogFields {

    public static final String RESERVATION_ID = "reservationId";

    private LogFields() {
    }

    /**
     * Puts the reservation id on every log line until the returned handle is closed. Use with
     * try-with-resources, so a pooled thread never carries one reservation's id into the next.
     */
    public static MDC.MDCCloseable reservation(UUID reservationId) {
        return MDC.putCloseable(RESERVATION_ID, String.valueOf(reservationId));
    }
}
