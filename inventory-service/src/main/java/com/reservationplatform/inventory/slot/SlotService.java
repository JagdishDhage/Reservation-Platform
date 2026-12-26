package com.reservationplatform.inventory.slot;

import java.util.UUID;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.reservationplatform.inventory.cache.SlotViewCache;

/** Create, read and release. Holding a seat is done by a {@code HoldStrategy}. */
@Service
public class SlotService {

    private final SlotRepository slots;
    private final SlotViewCache cache;

    public SlotService(SlotRepository slots, SlotViewCache cache) {
        this.slots = slots;
        this.cache = cache;
    }

    @Transactional
    public SlotView create(int capacity) {
        UUID id = UUID.randomUUID();
        slots.insert(id, capacity);
        return new SlotView(id, capacity, capacity, 0);
    }

    /** Through the cache (Redis job 2); Postgres when the cache misses or Redis is down. */
    public SlotView get(UUID id) {
        return cache.get(id).orElseThrow(() -> new SlotNotFoundException(id));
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
