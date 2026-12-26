package com.reservationplatform.reservation.saga;

import java.util.EnumMap;
import java.util.Map;
import java.util.Optional;

import com.reservationplatform.reservation.reservation.ReservationStatus;

/**
 * THE list of legal moves. Every status change in this service is looked up here; nothing else
 * decides what may follow what. A pair that is not in the table is illegal, and the caller
 * ignores the event (it is late or duplicated) or rejects the request.
 *
 * <pre>
 * PENDING             --SLOT_HELD-------------->  SLOT_HELD
 * PENDING             --SLOT_REJECTED---------->  REJECTED_NO_SLOT
 * SLOT_HELD           --PAYMENT_SUCCEEDED------>  CONFIRMED
 * SLOT_HELD           --PAYMENT_FAILED--------->  PAYMENT_FAILED       (sends ReleaseSlot)
 * SLOT_HELD           --SLOT_RELEASED---------->  EXPIRED              (the hold timed out first)
 * PAYMENT_FAILED      --SLOT_RELEASED---------->  CANCELLED
 * PAYMENT_FAILED      --COMPENSATION_EXHAUSTED->  COMPENSATION_FAILED  (parked on the DLQ)
 * COMPENSATION_FAILED --SLOT_RELEASED---------->  CANCELLED            (a late answer, or expiry)
 * COMPENSATION_FAILED --COMPENSATION_REPLAYED-->  PAYMENT_FAILED       (a human retries)
 * </pre>
 *
 * Pure Java, no I/O: tested exhaustively by ReservationStateMachineTest.
 */
public final class ReservationStateMachine {

    private final Map<ReservationStatus, Map<SagaTrigger, ReservationStatus>> transitions =
            new EnumMap<>(ReservationStatus.class);

    public ReservationStateMachine() {
        allow(ReservationStatus.PENDING, SagaTrigger.SLOT_HELD, ReservationStatus.SLOT_HELD);
        allow(ReservationStatus.PENDING, SagaTrigger.SLOT_REJECTED, ReservationStatus.REJECTED_NO_SLOT);
        allow(ReservationStatus.SLOT_HELD, SagaTrigger.PAYMENT_SUCCEEDED, ReservationStatus.CONFIRMED);
        allow(ReservationStatus.SLOT_HELD, SagaTrigger.PAYMENT_FAILED, ReservationStatus.PAYMENT_FAILED);
        allow(ReservationStatus.SLOT_HELD, SagaTrigger.SLOT_RELEASED, ReservationStatus.EXPIRED);
        allow(ReservationStatus.PAYMENT_FAILED, SagaTrigger.SLOT_RELEASED, ReservationStatus.CANCELLED);
        allow(ReservationStatus.PAYMENT_FAILED, SagaTrigger.COMPENSATION_EXHAUSTED, ReservationStatus.COMPENSATION_FAILED);
        allow(ReservationStatus.COMPENSATION_FAILED, SagaTrigger.SLOT_RELEASED, ReservationStatus.CANCELLED);
        allow(ReservationStatus.COMPENSATION_FAILED, SagaTrigger.COMPENSATION_REPLAYED, ReservationStatus.PAYMENT_FAILED);
    }

    /** The next status, or empty if {@code trigger} is not allowed in {@code from}. */
    public Optional<ReservationStatus> next(ReservationStatus from, SagaTrigger trigger) {
        return Optional.ofNullable(transitions.getOrDefault(from, Map.of()).get(trigger));
    }

    private void allow(ReservationStatus from, SagaTrigger trigger, ReservationStatus to) {
        transitions.computeIfAbsent(from, f -> new EnumMap<>(SagaTrigger.class)).put(trigger, to);
    }
}
