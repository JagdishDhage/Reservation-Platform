package com.reservationplatform.inventory.slot;

import java.util.UUID;

/**
 * Published (in-process, Spring application event) whenever a slot's {@code available} changes:
 * -1 for a hold, +1 for a release. Listeners react only AFTER the database transaction commits
 * ({@code @TransactionalEventListener}), so they never act on a change that is later rolled back.
 *
 * <p>Two listeners, both Redis helpers: the slot cache drops its copy, and the capacity guard
 * adjusts its counter. Publishing an event instead of calling them keeps the SQL classes free of
 * Redis code, and means no seat-changing path can forget to tell them.
 */
public record SlotSeatsChanged(UUID slotId, int delta) {
}
