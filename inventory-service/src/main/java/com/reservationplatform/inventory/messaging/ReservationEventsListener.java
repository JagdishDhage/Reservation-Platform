package com.reservationplatform.inventory.messaging;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;

import com.reservationplatform.common.deadletter.RetryTopicGate;
import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.tracing.LogFields;

/**
 * Consumes {@code reservation.events}: the orchestrator's requests and commands. Kafka commits the
 * offset only after this method returns, so a crash mid-way means the event is delivered again:
 * at least once. Every handler makes that redelivery harmless.
 *
 * <p>If handling throws, the consumer's error handler (Phase 5, {@code MessagingConfig}) sends the
 * record to {@code reservation.events.retry} and moves on; {@link #onRetry} tries it again after a
 * backoff, and after the last attempt it is parked on {@code reservation.events.dlq}.
 */
public class ReservationEventsListener {

    static final String GROUP = "inventory-service";

    private final EventEnvelopeCodec codec;
    private final ReservationRequestedHandler holdHandler;
    private final ReleaseSlotHandler releaseHandler;
    private final ReservationConfirmedHandler confirmHandler;
    private final PoisonPill poisonPill;
    private final RetryTopicGate retryGate;
    private final boolean naive;

    public ReservationEventsListener(EventEnvelopeCodec codec, ReservationRequestedHandler holdHandler,
                                     ReleaseSlotHandler releaseHandler, ReservationConfirmedHandler confirmHandler,
                                     PoisonPill poisonPill, RetryTopicGate retryGate, boolean naive) {
        this.codec = codec;
        this.holdHandler = holdHandler;
        this.releaseHandler = releaseHandler;
        this.confirmHandler = confirmHandler;
        this.poisonPill = poisonPill;
        this.retryGate = retryGate;
        this.naive = naive;
    }

    @KafkaListener(topics = Topics.RESERVATION_EVENTS, groupId = GROUP)
    public void onMessage(String json) {
        handle(json);
    }

    /** Second chances. Same handling; the gate skips other groups' records and waits out the backoff. */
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
            poisonPill.check(event);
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
}
