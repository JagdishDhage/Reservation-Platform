package com.reservationplatform.common.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

class EventEnvelopeCodecTest {

    private final EventEnvelopeCodec codec = new EventEnvelopeCodec();

    @Test
    void roundTripKeepsEveryField() {
        ObjectNode payload = codec.mapper().createObjectNode()
                .put("slotId", "a7c3c0de-0000-0000-0000-000000000001")
                .put("amountCents", 2500);
        EventEnvelope original = new EventEnvelope(
                UUID.randomUUID(), "ReservationRequested", UUID.randomUUID(),
                Instant.parse("2026-12-24T10:15:30.123456Z"), 1,
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", payload);

        EventEnvelope decoded = codec.fromJson(codec.toJson(original));

        assertThat(decoded).isEqualTo(original);
    }

    @Test
    void wireFormatUsesTheAgreedFieldNamesAndIsoTimestamps() {
        EventEnvelope event = new EventEnvelope(
                UUID.fromString("11111111-1111-1111-1111-111111111111"), "SlotHeld",
                UUID.fromString("22222222-2222-2222-2222-222222222222"),
                Instant.parse("2026-12-24T10:15:30Z"), 1, null,
                codec.mapper().createObjectNode());

        JsonNode json = codec.mapper().readTree(codec.toJson(event));

        assertThat(json.get("eventId").asString()).isEqualTo("11111111-1111-1111-1111-111111111111");
        assertThat(json.get("type").asString()).isEqualTo("SlotHeld");
        assertThat(json.get("aggregateId").asString()).isEqualTo("22222222-2222-2222-2222-222222222222");
        // ISO-8601 string, not epoch numbers: readable in the Redpanda console and in logs.
        assertThat(json.get("occurredAt").asString()).isEqualTo("2026-12-24T10:15:30Z");
        assertThat(json.get("schemaVersion").asInt()).isEqualTo(1);
        assertThat(json.has("traceparent")).isTrue();
        assertThat(json.get("payload").isObject()).isTrue();
    }

    @Test
    void unknownFieldsFromANewerProducerAreIgnored() {
        String json = """
                {"eventId":"11111111-1111-1111-1111-111111111111","type":"SlotHeld",
                 "aggregateId":"22222222-2222-2222-2222-222222222222",
                 "occurredAt":"2026-12-24T10:15:30Z","schemaVersion":2,
                 "traceparent":null,"payload":{},"addedInAFutureVersion":"x"}
                """;

        assertThat(codec.fromJson(json).schemaVersion()).isEqualTo(2);
    }

    @Test
    void malformedJsonIsRejectedWithOneClearException() {
        assertThatThrownBy(() -> codec.fromJson("{not json"))
                .isInstanceOf(EventSerializationException.class);
    }

    @Test
    void validJsonWithoutAnEventIdIsRejected() {
        // Without eventId the consumer cannot dedupe, so this must never be accepted.
        String json = """
                {"type":"SlotHeld","aggregateId":"22222222-2222-2222-2222-222222222222",
                 "occurredAt":"2026-12-24T10:15:30Z","schemaVersion":1,"payload":{}}
                """;

        assertThatThrownBy(() -> codec.fromJson(json))
                .isInstanceOf(EventSerializationException.class);
    }

    @Test
    void newEventGetsAFreshIdEveryTime() {
        JsonNode payload = codec.mapper().createObjectNode();
        UUID reservationId = UUID.randomUUID();

        EventEnvelope first = EventEnvelope.newEvent("SlotHeld", reservationId, 1, null, payload);
        EventEnvelope second = EventEnvelope.newEvent("SlotHeld", reservationId, 1, null, payload);

        assertThat(first.eventId()).isNotEqualTo(second.eventId());
    }

    @Test
    void blankTypeAndZeroSchemaVersionAreRejectedAtConstruction() {
        JsonNode payload = codec.mapper().createObjectNode();

        assertThatThrownBy(() -> EventEnvelope.newEvent(" ", UUID.randomUUID(), 1, null, payload))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> EventEnvelope.newEvent("SlotHeld", UUID.randomUUID(), 0, null, payload))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
