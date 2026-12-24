package com.reservationplatform.common.event;

/**
 * An event could not be turned into JSON, or JSON could not be turned into a valid event.
 * Unchecked because the caller cannot recover inline; the message has to be parked (DLQ).
 */
public class EventSerializationException extends RuntimeException {

    public EventSerializationException(String message, Throwable cause) {
        super(message, cause);
    }
}
