package com.reservationplatform.common.deadletter;

import java.nio.charset.StandardCharsets;

import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

/**
 * Kafka headers that travel with a failed record to {@code <topic>.retry} and {@code <topic>.dlq}.
 * The record's key and value are never changed: the DLQ holds the original payload, byte for byte.
 */
public final class DeadLetterHeaders {

    /** The topic the record was first published to (where a replay sends it back). */
    public static final String ORIGINAL_TOPIC = "x-original-topic";
    /** The consumer group that failed to handle it. Other groups on the same topic ignore its retries. */
    public static final String FAILED_GROUP = "x-failed-group";
    /** How many times that group has tried so far (1 = only the first delivery). */
    public static final String ATTEMPTS = "x-attempts";
    /** Epoch milliseconds before which the retry consumer must not try again (the backoff). */
    public static final String NOT_BEFORE = "x-not-before";
    public static final String ERROR_CLASS = "x-error-class";
    public static final String ERROR_MESSAGE = "x-error-message";
    /** Set by the replay tool: {@code <dlq topic>@<partition>:<offset>} the record came from. */
    public static final String REPLAYED_FROM = "x-replayed-from";

    private DeadLetterHeaders() {
    }

    /** The last value of a header as text, or null if absent. */
    public static String text(Headers headers, String name) {
        Header header = headers.lastHeader(name);
        return header == null || header.value() == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    static void put(Headers headers, String name, String value) {
        headers.remove(name);
        headers.add(name, value.getBytes(StandardCharsets.UTF_8));
    }

    /** True for the headers this package writes; the replay tool strips them so retries start fresh. */
    public static boolean isDeadLetterHeader(String name) {
        return name.equals(ORIGINAL_TOPIC) || name.equals(FAILED_GROUP) || name.equals(ATTEMPTS)
                || name.equals(NOT_BEFORE) || name.equals(ERROR_CLASS) || name.equals(ERROR_MESSAGE)
                || name.equals(REPLAYED_FROM);
    }
}
