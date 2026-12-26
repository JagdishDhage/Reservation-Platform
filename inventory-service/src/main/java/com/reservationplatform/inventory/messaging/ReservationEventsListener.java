package com.reservationplatform.inventory.messaging;

import org.springframework.kafka.annotation.KafkaListener;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;

/**
 * Consumes {@code reservation.events}: the orchestrator's requests and commands. Kafka commits the
 * offset only after this method returns, so a crash mid-way means the event is delivered again:
 * at least once. Every handler makes that redelivery harmless.
 */
public class ReservationEventsListener {

    private final EventEnvelopeCodec codec;
    private final ReservationRequestedHandler holdHandler;
    private final ReleaseSlotHandler releaseHandler;
    private final ReservationConfirmedHandler confirmHandler;
    private final boolean naive;

    public ReservationEventsListener(EventEnvelopeCodec codec, ReservationRequestedHandler holdHandler,
                                     ReleaseSlotHandler releaseHandler, ReservationConfirmedHandler confirmHandler,
                                     boolean naive) {
        this.codec = codec;
        this.holdHandler = holdHandler;
        this.releaseHandler = releaseHandler;
        this.confirmHandler = confirmHandler;
        this.naive = naive;
    }

    @KafkaListener(topics = Topics.RESERVATION_EVENTS, groupId = "inventory-service")
    public void onMessage(String json) {
        EventEnvelope event = codec.fromJson(json);
        switch (event.type()) {
            case Events.RESERVATION_REQUESTED -> {
                if (naive) {
                    holdHandler.handleNaively(event);
                } else {
                    holdHandler.handle(event);
                }
            }
            case Events.RELEASE_SLOT -> releaseHandler.handle(event);
            case Events.RESERVATION_CONFIRMED -> confirmHandler.handle(event);
            default -> {
                // Not for inventory (e.g. PaymentRequested on the same topic).
            }
        }
    }
}
