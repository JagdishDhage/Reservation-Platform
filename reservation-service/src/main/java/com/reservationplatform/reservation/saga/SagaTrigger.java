package com.reservationplatform.reservation.saga;

/** Everything that can move a reservation: an answer from another service, or a decision of ours. */
public enum SagaTrigger {
    /** inventory: a seat is held. */
    SLOT_HELD,
    /** inventory: no seat (sold out or unknown slot). */
    SLOT_REJECTED,
    /** inventory: the seat was given back (compensation, or the hold expired). */
    SLOT_RELEASED,
    /** payment: charged. */
    PAYMENT_SUCCEEDED,
    /** payment: declined. */
    PAYMENT_FAILED,
    /** ours: ReleaseSlot was sent the maximum number of times and never answered. */
    COMPENSATION_EXHAUSTED,
    /** a human: retry a compensation that gave up. */
    COMPENSATION_REPLAYED
}
