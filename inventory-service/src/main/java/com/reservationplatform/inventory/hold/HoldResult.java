package com.reservationplatform.inventory.hold;

/** Outcome of one hold attempt. */
public enum HoldResult {
    /** A seat was taken for this reservation by this call. */
    HELD,
    /** This reservation already had a hold. Nothing changed (safe retry). */
    ALREADY_HELD,
    /** The slot exists but has no seat left. */
    NO_SLOT,
    /** No slot with that id. */
    SLOT_NOT_FOUND
}
