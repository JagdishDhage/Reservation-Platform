package com.reservationplatform.reservation.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.inbox.IdempotentConsumer;
import com.reservationplatform.reservation.reservation.ReservationRepository;
import com.reservationplatform.reservation.reservation.ReservationStatus;

/**
 * Inventory's answers: {@code SlotHeld} moves the reservation to SLOT_HELD, {@code SlotRejected}
 * to REJECTED_NO_SLOT.
 *
 * <p>Two layers make duplicates harmless: the inbox ({@code processed_message}) skips an event
 * already processed, and the status transition only applies from PENDING, so even a different
 * event about the same reservation cannot move it backwards.
 */
@Component
public class InventoryEventsListener {

    private static final Logger log = LoggerFactory.getLogger(InventoryEventsListener.class);

    private final EventEnvelopeCodec codec;
    private final IdempotentConsumer inbox;
    private final ReservationRepository reservations;

    public InventoryEventsListener(EventEnvelopeCodec codec, IdempotentConsumer inbox,
                                   ReservationRepository reservations) {
        this.codec = codec;
        this.inbox = inbox;
        this.reservations = reservations;
    }

    @KafkaListener(topics = Topics.INVENTORY_EVENTS, groupId = "reservation-service")
    public void onMessage(String json) {
        EventEnvelope event = codec.fromJson(json);
        ReservationStatus target = switch (event.type()) {
            case Events.SLOT_HELD -> ReservationStatus.SLOT_HELD;
            case Events.SLOT_REJECTED -> ReservationStatus.REJECTED_NO_SLOT;
            default -> null;
        };
        if (target == null) {
            return; // not an event this service reacts to
        }
        boolean applied = inbox.processOnce(event.eventId(), event.type(), () -> {
            if (reservations.transition(event.aggregateId(), ReservationStatus.PENDING, target) == 0) {
                log.info("Ignored {} for reservation {}: it is no longer PENDING", event.type(), event.aggregateId());
            }
        });
        if (!applied) {
            log.debug("Duplicate {} {} skipped", event.type(), event.eventId());
        }
    }
}
