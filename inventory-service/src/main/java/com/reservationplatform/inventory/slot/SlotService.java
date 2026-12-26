package com.reservationplatform.inventory.slot;

import java.util.UUID;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Create, read and release. Holding a seat is done by a {@code HoldStrategy}. */
@Service
public class SlotService {

    private final SlotRepository slots;

    public SlotService(SlotRepository slots) {
        this.slots = slots;
    }

    @Transactional
    public SlotView create(int capacity) {
        UUID id = UUID.randomUUID();
        slots.insert(id, capacity);
        return new SlotView(id, capacity, capacity, 0);
    }

    @Transactional(readOnly = true)
    public SlotView get(UUID id) {
        return slots.findById(id).orElseThrow(() -> new SlotNotFoundException(id));
    }

    /**
     * Gives the seat back. The hold's status change and the seat count change happen in one
     * transaction, so they can never disagree. Releasing twice is a no-op the second time.
     */
    @Transactional
    public ReleaseResult release(UUID slotId, UUID reservationId) {
        if (slots.markHoldReleased(slotId, reservationId) == 0) {
            if (!slots.exists(slotId)) {
                throw new SlotNotFoundException(slotId);
            }
            return ReleaseResult.NOT_HELD;
        }
        slots.incrementAvailable(slotId);
        return ReleaseResult.RELEASED;
    }

    public enum ReleaseResult {
        /** The hold was active and its seat is now available again. */
        RELEASED,
        /** No active hold for this reservation on this slot (never held, or already released). */
        NOT_HELD
    }
}
