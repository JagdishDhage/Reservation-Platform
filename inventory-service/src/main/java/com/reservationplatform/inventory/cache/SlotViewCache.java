package com.reservationplatform.inventory.cache;

import java.util.Optional;
import java.util.UUID;

import com.reservationplatform.inventory.slot.SlotView;

/**
 * Cache-aside for {@code GET /slots/{id}} (Redis job 2). The cache is only a copy: Postgres is
 * the source of truth, and every implementation falls back to it when Redis is unreachable.
 *
 * <p>Two implementations, to demonstrate failure mode 6 (cache stampede): {@link NaiveSlotViewCache}
 * and {@link StampedeProtectedSlotViewCache}.
 */
public interface SlotViewCache {

    /** The slot, from the cache if possible, else from Postgres. Empty if no such slot. */
    Optional<SlotView> get(UUID slotId);

    /** Drops the cached copy. Called after a committed change to the slot. */
    void evict(UUID slotId);
}
