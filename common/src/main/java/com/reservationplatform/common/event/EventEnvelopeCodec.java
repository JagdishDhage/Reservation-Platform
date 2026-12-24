package com.reservationplatform.common.event;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * Turns an {@link EventEnvelope} into JSON and back.
 *
 * <p>Why a dedicated codec instead of each service using its own ObjectMapper:
 * the producer (writing the outbox) and every consumer must agree byte-for-byte on the
 * format. One shared codec removes "works in my service" serialization drift.
 *
 * <p>Thread-safe: a configured {@link JsonMapper} is immutable, so one instance can be
 * shared by all threads.
 */
public final class EventEnvelopeCodec {

    private final JsonMapper mapper;

    public EventEnvelopeCodec() {
        this.mapper = JsonMapper.builder()
                // Tolerate fields added by a newer producer. Without this, adding one field
                // to the envelope would break every consumer that has not been redeployed.
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .build();
    }

    public String toJson(EventEnvelope envelope) {
        try {
            return mapper.writeValueAsString(envelope);
        } catch (JacksonException e) {
            throw new EventSerializationException("Could not serialize event " + envelope.eventId(), e);
        }
    }

    /**
     * Parses an envelope. Malformed input throws {@link EventSerializationException};
     * in Phase 5 that exception is what routes a poison message to the DLQ.
     */
    public EventEnvelope fromJson(String json) {
        try {
            return mapper.readValue(json, EventEnvelope.class);
        } catch (JacksonException | IllegalArgumentException | NullPointerException e) {
            // IllegalArgument / NullPointer come from the record's validation in its
            // constructor: valid JSON but an invalid envelope is still a bad message.
            throw new EventSerializationException("Could not deserialize event envelope", e);
        }
    }

    /** Exposed so services can map {@code payload} to their own records with the same settings. */
    public JsonMapper mapper() {
        return mapper;
    }
}
