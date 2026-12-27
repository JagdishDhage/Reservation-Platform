package com.reservationplatform.notification.messaging;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;

import com.reservationplatform.common.deadletter.RetryTopicGate;
import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.tracing.LogFields;

/**
 * Reads {@code reservation.events} and reacts only to the final events. Same shape as the other
 * consumers: commit after the method returns (at least once), retry topic then DLQ on failure.
 * With Kafka observation on, each record's {@code traceparent} header makes this the last hop
 * of the reservation's trace.
 */
public class ReservationOutcomeListener {

    static final String GROUP = "notification-service";

    private final EventEnvelopeCodec codec;
    private final ReservationOutcomeHandler handler;
    private final RetryTopicGate retryGate;

    public ReservationOutcomeListener(EventEnvelopeCodec codec, ReservationOutcomeHandler handler,
                                      RetryTopicGate retryGate) {
        this.codec = codec;
        this.handler = handler;
        this.retryGate = retryGate;
    }

    @KafkaListener(topics = Topics.RESERVATION_EVENTS, groupId = GROUP)
    public void onMessage(String json) {
        handle(json);
    }

    @KafkaListener(topics = Topics.RESERVATION_EVENTS + ".retry", groupId = GROUP + "-retry")
    public void onRetry(ConsumerRecord<String, String> record) throws InterruptedException {
        if (retryGate.admit(record)) {
            handle(record.value());
        }
    }

    private void handle(String json) {
        EventEnvelope event = codec.fromJson(json);
        try (var ignored = LogFields.reservation(event.aggregateId())) {
            handler.handle(event);
        }
    }
}
