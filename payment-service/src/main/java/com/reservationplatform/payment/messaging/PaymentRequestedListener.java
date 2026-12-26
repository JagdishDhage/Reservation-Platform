package com.reservationplatform.payment.messaging;

import org.springframework.kafka.annotation.KafkaListener;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;

/**
 * Consumes {@code reservation.events} and reacts only to {@code PaymentRequested}. The offset is
 * committed after this method returns, so a crash mid-way means redelivery (at least once); the
 * handler makes that harmless.
 */
public class PaymentRequestedListener {

    private final EventEnvelopeCodec codec;
    private final PaymentRequestedHandler handler;

    public PaymentRequestedListener(EventEnvelopeCodec codec, PaymentRequestedHandler handler) {
        this.codec = codec;
        this.handler = handler;
    }

    @KafkaListener(topics = Topics.RESERVATION_EVENTS, groupId = "payment-service")
    public void onMessage(String json) {
        EventEnvelope event = codec.fromJson(json);
        if (Events.PAYMENT_REQUESTED.equals(event.type())) {
            handler.handle(event);
        }
    }
}
