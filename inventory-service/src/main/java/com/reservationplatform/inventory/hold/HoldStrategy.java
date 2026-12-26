package com.reservationplatform.inventory.hold;

import java.util.UUID;

/**
 * Takes one seat of a slot for a reservation.
 *
 * <p>Three implementations exist on purpose (CLAUDE.md rule 6, "naive first"):
 * <ul>
 *   <li>{@link ConditionalUpdateHoldStrategy}: the FIX, and the default.</li>
 *   <li>{@link NaiveReadThenWriteHoldStrategy}: the bug, enabled with
 *       {@code demo.naive.last-slot-race=true}.</li>
 *   <li>{@link RedisLockHoldStrategy}: an EXPERIMENT showing a distributed lock is not enough,
 *       enabled with {@code demo.experiment.redis-lock=true}.</li>
 * </ul>
 */
public interface HoldStrategy {

    HoldResult hold(UUID slotId, UUID reservationId);
}
