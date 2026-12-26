package com.reservationplatform.inventory.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.inbox.IdempotentConsumer;
import com.reservationplatform.inventory.slot.SlotRepository;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * The reservation was paid: mark its hold CONFIRMED so the expiry job never releases it.
 *
 * <p>Known race, stated honestly: if the hold expired before this event arrived, the seat is
 * already back in the pool and the customer has paid. 0 rows changed tells us; we log an error
 * and count {@code inventory.confirm.hold.missing}. The fix in a real system is a refund (or
 * re-taking a seat if one is free); refunds are not part of this project. The hold TTL (10 min)
 * is far longer than the saga normally takes (well under a second in the demos), so this needs a
 * stuck consumer or a very slow provider to happen.
 */
public class ReservationConfirmedHandler {

    private static final Logger log = LoggerFactory.getLogger(ReservationConfirmedHandler.class);

    private final IdempotentConsumer inbox;
    private final SlotRepository slots;
    private final EventEnvelopeCodec codec;
    private final Counter holdMissing;

    public ReservationConfirmedHandler(IdempotentConsumer inbox, SlotRepository slots, EventEnvelopeCodec codec,
                                       MeterRegistry meters) {
        this.inbox = inbox;
        this.slots = slots;
        this.codec = codec;
        this.holdMissing = Counter.builder("inventory.confirm.hold.missing")
                .description("Confirmed reservations whose hold was no longer HELD (expired first)")
                .register(meters);
    }

    public boolean handle(EventEnvelope event) {
        Events.ReservationConfirmed confirmed =
                codec.mapper().treeToValue(event.payload(), Events.ReservationConfirmed.class);
        return inbox.processOnce(event.eventId(), event.type(), () -> {
            if (slots.confirmHold(confirmed.reservationId()) == 0) {
                holdMissing.increment();
                log.error("Reservation {} is confirmed but its hold is not HELD (expired first?). Needs a refund.",
                        confirmed.reservationId());
            }
        });
    }
}
