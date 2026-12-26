package com.reservationplatform.inventory.messaging;

import org.springframework.kafka.annotation.KafkaListener;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;

/**
 * Consumes {@code reservation.events}. Kafka commits the offset only after this method returns,
 * so a crash mid-way means the event is delivered again: at least once. The handler makes that
 * redelivery harmless.
 */
public class ReservationEventsListener {

    private final EventEnvelopeCodec codec;
    private final ReservationRequestedHandler handler;
    private final boolean naive;

    public ReservationEventsListener(EventEnvelopeCodec codec, ReservationRequestedHandler handler, boolean naive) {
        this.codec = codec;
        this.handler = handler;
        this.naive = naive;
    }

    @KafkaListener(topics = Topics.RESERVATION_EVENTS, groupId = "inventory-service")
    public void onMessage(String json) {
        EventEnvelope event = codec.fromJson(json);
        if (!Events.RESERVATION_REQUESTED.equals(event.type())) {
            return;
        }
        if (naive) {
            handler.handleNaively(event);
        } else {
            handler.handle(event);
        }
    }
}
