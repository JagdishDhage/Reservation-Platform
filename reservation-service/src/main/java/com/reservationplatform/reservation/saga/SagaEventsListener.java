package com.reservationplatform.reservation.saga;

import org.springframework.kafka.annotation.KafkaListener;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.reservation.messaging.Events;
import com.reservationplatform.reservation.messaging.Topics;

/**
 * The orchestrator's ears: every answer from inventory and payment, translated into a trigger.
 * Records are keyed by reservationId, so all answers about one reservation come in order from
 * one partition.
 */
public class SagaEventsListener {

    private final EventEnvelopeCodec codec;
    private final SagaOrchestrator orchestrator;

    public SagaEventsListener(EventEnvelopeCodec codec, SagaOrchestrator orchestrator) {
        this.codec = codec;
        this.orchestrator = orchestrator;
    }

    @KafkaListener(topics = {Topics.INVENTORY_EVENTS, Topics.PAYMENT_EVENTS}, groupId = "reservation-service")
    public void onMessage(String json) {
        EventEnvelope event = codec.fromJson(json);
        SagaTrigger trigger = switch (event.type()) {
            case Events.SLOT_HELD -> SagaTrigger.SLOT_HELD;
            case Events.SLOT_REJECTED -> SagaTrigger.SLOT_REJECTED;
            case Events.SLOT_RELEASED -> SagaTrigger.SLOT_RELEASED;
            case Events.PAYMENT_SUCCEEDED -> SagaTrigger.PAYMENT_SUCCEEDED;
            case Events.PAYMENT_FAILED -> SagaTrigger.PAYMENT_FAILED;
            default -> null;
        };
        if (trigger != null) {
            orchestrator.onEvent(event, trigger);
        }
    }
}
