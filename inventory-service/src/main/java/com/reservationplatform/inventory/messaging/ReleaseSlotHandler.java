package com.reservationplatform.inventory.messaging;

import java.util.concurrent.ThreadLocalRandom;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.inbox.IdempotentConsumer;
import com.reservationplatform.common.outbox.OutboxWriter;
import com.reservationplatform.inventory.slot.SlotRepository;

/**
 * Compensation: payment failed, so give the seat back and say so ({@code SlotReleased}).
 *
 * <p>Safe to repeat, in two ways. The same event twice is skipped by the inbox. A NEW ReleaseSlot
 * for the same reservation (the orchestrator retrying because it heard nothing back) finds the
 * hold already RELEASED: {@code UPDATE ... WHERE status = 'HELD'} changes 0 rows, no seat is given
 * back twice, and it still answers {@code SlotReleased} so the orchestrator can finish.
 *
 * <p>The chaos switch {@code inventory.chaos.release-fail-rate} makes a share of releases throw
 * INSIDE the transaction, so nothing is applied and the marker is rolled back too. That is how
 * the demos and tests make compensation fail.
 */
public class ReleaseSlotHandler {

    private final IdempotentConsumer inbox;
    private final SlotRepository slots;
    private final OutboxWriter outbox;
    private final EventEnvelopeCodec codec;
    private final double failRate;

    public ReleaseSlotHandler(IdempotentConsumer inbox, SlotRepository slots, OutboxWriter outbox,
                              EventEnvelopeCodec codec, double failRate) {
        this.inbox = inbox;
        this.slots = slots;
        this.outbox = outbox;
        this.codec = codec;
        this.failRate = failRate;
    }

    /** @return true if this delivery had an effect, false if it was a duplicate. */
    public boolean handle(EventEnvelope event) {
        Events.ReleaseSlot command = codec.mapper().treeToValue(event.payload(), Events.ReleaseSlot.class);
        return inbox.processOnce(event.eventId(), event.type(), () -> {
            if (failRate > 0 && ThreadLocalRandom.current().nextDouble() < failRate) {
                throw new SimulatedReleaseFailure("release of reservation " + command.reservationId()
                        + " failed (inventory.chaos.release-fail-rate=" + failRate + ")");
            }
            boolean released = slots.markHoldReleased(command.slotId(), command.reservationId()) == 1;
            if (released) {
                slots.incrementAvailable(command.slotId());
            }
            outbox.append(Topics.INVENTORY_EVENTS, Events.SLOT_RELEASED, command.reservationId(),
                    new Events.SlotReleased(command.reservationId(), command.slotId(),
                            Events.REASON_COMPENSATION, released));
        });
    }
}
