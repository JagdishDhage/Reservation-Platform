package com.reservationplatform.reservation.saga;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;

import com.reservationplatform.common.deadletter.RetryTopicGate;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.tracing.LogFields;
import com.reservationplatform.reservation.messaging.Events;
import com.reservationplatform.reservation.messaging.Topics;

/**
 * The orchestrator's ears: every answer from inventory and payment, translated into a trigger.
 * Records are keyed by reservationId, so all answers about one reservation come in order from
 * one partition.
 */
public class SagaEventsListener {

    static final String GROUP = "reservation-service";

    private final EventEnvelopeCodec codec;
    private final SagaOrchestrator orchestrator;
    private final RetryTopicGate retryGate;

    public SagaEventsListener(EventEnvelopeCodec codec, SagaOrchestrator orchestrator, RetryTopicGate retryGate) {
        this.codec = codec;
        this.orchestrator = orchestrator;
        this.retryGate = retryGate;
    }

    @KafkaListener(topics = {Topics.INVENTORY_EVENTS, Topics.PAYMENT_EVENTS}, groupId = GROUP)
    public void onMessage(String json) {
        handle(json);
    }

    /** Phase 5: second chances after a failure (backoff, then {@code <topic>.dlq}). */
    @KafkaListener(topics = {Topics.INVENTORY_EVENTS + ".retry", Topics.PAYMENT_EVENTS + ".retry"},
            groupId = GROUP + "-retry")
    public void onRetry(ConsumerRecord<String, String> record) throws InterruptedException {
        if (retryGate.admit(record)) {
            handle(record.value());
        }
    }

    private void handle(String json) {
        EventEnvelope event = codec.fromJson(json);
        // Phase 6: log lines from here on carry this reservation's id (the topic key).
        try (var ignored = LogFields.reservation(event.aggregateId())) {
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
}
