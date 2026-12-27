package com.reservationplatform.payment.messaging;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;

import com.reservationplatform.common.deadletter.RetryTopicGate;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.tracing.LogFields;

/**
 * Consumes {@code reservation.events} and reacts only to {@code PaymentRequested}. The offset is
 * committed after this method returns, so a crash mid-way means redelivery (at least once); the
 * handler makes that harmless.
 */
public class PaymentRequestedListener {

    static final String GROUP = "payment-service";

    private final EventEnvelopeCodec codec;
    private final PaymentRequestedHandler handler;
    private final RetryTopicGate retryGate;

    public PaymentRequestedListener(EventEnvelopeCodec codec, PaymentRequestedHandler handler,
                                    RetryTopicGate retryGate) {
        this.codec = codec;
        this.handler = handler;
        this.retryGate = retryGate;
    }

    @KafkaListener(topics = Topics.RESERVATION_EVENTS, groupId = GROUP)
    public void onMessage(String json) {
        handle(json);
    }

    /** Phase 5: second chances after a failure (backoff, then reservation.events.dlq). */
    @KafkaListener(topics = Topics.RESERVATION_EVENTS + ".retry", groupId = GROUP + "-retry")
    public void onRetry(ConsumerRecord<String, String> record) throws InterruptedException {
        if (retryGate.admit(record)) {
            handle(record.value());
        }
    }

    private void handle(String json) {
        EventEnvelope event = codec.fromJson(json);
        // Phase 6: log lines from here on carry this reservation's id (the topic key).
        try (var ignored = LogFields.reservation(event.aggregateId())) {
            if (Events.PAYMENT_REQUESTED.equals(event.type())) {
                handler.handle(event);
            }
        }
    }
}
