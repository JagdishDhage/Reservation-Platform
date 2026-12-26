package com.reservationplatform.inventory.messaging;

import org.springframework.transaction.support.TransactionTemplate;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.inbox.IdempotentConsumer;
import com.reservationplatform.common.outbox.OutboxWriter;
import com.reservationplatform.inventory.hold.ConditionalUpdateHoldStrategy;
import com.reservationplatform.inventory.hold.HoldResult;

/**
 * Reacts to {@code ReservationRequested}: hold a seat (Phase 1 fix), then tell reservation-service
 * the answer ({@code SlotHeld} or {@code SlotRejected}) through the outbox.
 *
 * <p>Two versions, to demonstrate failure mode 3 (duplicate delivery):
 * <ul>
 *   <li>{@link #handle}: FIXED. The hold, the answer event and the processed_message row are
 *       one transaction (the inbox). A redelivered event changes nothing.</li>
 *   <li>{@link #handleNaively}: NAIVE ({@code demo.naive.duplicate-delivery=true}). Applies every
 *       message it receives. The hold itself survives (slot_hold's primary key on reservation_id
 *       turns a second hold into ALREADY_HELD), but every copy emits another SlotHeld event.
 *       Downstream, each of those would trigger another step; in Phase 3 that is another charge.</li>
 * </ul>
 */
public class ReservationRequestedHandler {

    private final ConditionalUpdateHoldStrategy hold;
    private final OutboxWriter outbox;
    private final IdempotentConsumer inbox;
    private final TransactionTemplate tx;
    private final EventEnvelopeCodec codec;

    public ReservationRequestedHandler(ConditionalUpdateHoldStrategy hold, OutboxWriter outbox,
                                       IdempotentConsumer inbox, TransactionTemplate tx, EventEnvelopeCodec codec) {
        this.hold = hold;
        this.outbox = outbox;
        this.inbox = inbox;
        this.tx = tx;
        this.codec = codec;
    }

    /** @return true if this delivery had an effect, false if it was a duplicate. */
    public boolean handle(EventEnvelope event) {
        return inbox.processOnce(event.eventId(), event.type(), () -> holdAndAnswer(event));
    }

    public boolean handleNaively(EventEnvelope event) {
        tx.executeWithoutResult(status -> holdAndAnswer(event));
        return true;
    }

    private void holdAndAnswer(EventEnvelope event) {
        Events.ReservationRequested request =
                codec.mapper().treeToValue(event.payload(), Events.ReservationRequested.class);
        HoldResult result = hold.hold(request.slotId(), request.reservationId());
        switch (result) {
            // ALREADY_HELD answers SlotHeld again: the seat IS held for this reservation.
            case HELD, ALREADY_HELD -> outbox.append(Topics.INVENTORY_EVENTS, Events.SLOT_HELD,
                    request.reservationId(), new Events.SlotHeld(request.reservationId(), request.slotId()));
            case NO_SLOT, SLOT_NOT_FOUND -> outbox.append(Topics.INVENTORY_EVENTS, Events.SLOT_REJECTED,
                    request.reservationId(),
                    new Events.SlotRejected(request.reservationId(), request.slotId(), result.name()));
        }
    }
}
