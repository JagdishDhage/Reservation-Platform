package com.reservationplatform.inventory.slot;

import java.util.UUID;

/**
 * A slot as the API shows it.
 *
 * @param activeHolds number of holds that take a seat: HELD (unpaid) or CONFIRMED (paid). Included so anyone (tests, k6, a human
 *        with curl) can check the invariant {@code available + activeHolds == capacity}. If
 *        {@code activeHolds > capacity}, the slot was oversold.
 */
public record SlotView(UUID id, int capacity, int available, int activeHolds) {
}
