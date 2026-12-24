package com.reservationplatform.common.event;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

import tools.jackson.databind.JsonNode;

/**
 * The one wire format for every event in the system (CLAUDE.md hard rule 4).
 *
 * <p>Why a fixed envelope instead of one class per event on the wire:
 * <ul>
 *   <li>{@code eventId} is what consumers dedupe on ({@code processed_message} table).
 *       If any event lacked it, that consumer could not be idempotent.</li>
 *   <li>{@code aggregateId} is the reservationId, and it is also the Kafka record key,
 *       so all events of one reservation land on one partition, in order.</li>
 *   <li>{@code schemaVersion} lets a consumer recognise a payload shape it does not
 *       understand yet, instead of mis-parsing it.</li>
 *   <li>{@code traceparent} (W3C trace context) lets one trace follow the saga across
 *       Kafka hops. It is nullable until tracing is wired up in Phase 6.</li>
 * </ul>
 *
 * <p>{@code payload} is kept as raw JSON on purpose: the envelope stays generic, and each
 * service maps the payload to its own record. No service has to depend on another
 * service's classes.
 */
public record EventEnvelope(
        UUID eventId,
        String type,
        UUID aggregateId,
        Instant occurredAt,
        int schemaVersion,
        String traceparent,
        JsonNode payload) {

    /** Fail at construction time: a broken envelope must never reach the outbox. */
    public EventEnvelope {
        Objects.requireNonNull(eventId, "eventId");
        Objects.requireNonNull(aggregateId, "aggregateId");
        Objects.requireNonNull(occurredAt, "occurredAt");
        Objects.requireNonNull(payload, "payload");
        if (type == null || type.isBlank()) {
            throw new IllegalArgumentException("type must not be blank");
        }
        if (schemaVersion < 1) {
            throw new IllegalArgumentException("schemaVersion must be >= 1, was " + schemaVersion);
        }
    }

    /**
     * Creates a brand-new event: fresh random eventId, occurredAt = now.
     * Use the canonical constructor only when rebuilding an event that already exists
     * (for example, reading it back from the outbox), so its eventId is preserved.
     */
    public static EventEnvelope newEvent(String type, UUID aggregateId, int schemaVersion,
                                         String traceparent, JsonNode payload) {
        return new EventEnvelope(UUID.randomUUID(), type, aggregateId, Instant.now(),
                schemaVersion, traceparent, payload);
    }
}
