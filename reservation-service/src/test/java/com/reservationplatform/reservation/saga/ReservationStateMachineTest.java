package com.reservationplatform.reservation.saga;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import com.reservationplatform.reservation.reservation.ReservationStatus;

/**
 * Every (status, trigger) pair, checked: the 9 legal moves go where CLAUDE.md says, and every
 * other pair (8 statuses x 7 triggers - 9 = 47 pairs) is rejected. Plain unit test, no I/O.
 */
class ReservationStateMachineTest {

    private static final Map<Pair, ReservationStatus> LEGAL = Map.of(
            new Pair(ReservationStatus.PENDING, SagaTrigger.SLOT_HELD), ReservationStatus.SLOT_HELD,
            new Pair(ReservationStatus.PENDING, SagaTrigger.SLOT_REJECTED), ReservationStatus.REJECTED_NO_SLOT,
            new Pair(ReservationStatus.SLOT_HELD, SagaTrigger.PAYMENT_SUCCEEDED), ReservationStatus.CONFIRMED,
            new Pair(ReservationStatus.SLOT_HELD, SagaTrigger.PAYMENT_FAILED), ReservationStatus.PAYMENT_FAILED,
            new Pair(ReservationStatus.SLOT_HELD, SagaTrigger.SLOT_RELEASED), ReservationStatus.EXPIRED,
            new Pair(ReservationStatus.PAYMENT_FAILED, SagaTrigger.SLOT_RELEASED), ReservationStatus.CANCELLED,
            new Pair(ReservationStatus.PAYMENT_FAILED, SagaTrigger.COMPENSATION_EXHAUSTED), ReservationStatus.COMPENSATION_FAILED,
            new Pair(ReservationStatus.COMPENSATION_FAILED, SagaTrigger.SLOT_RELEASED), ReservationStatus.CANCELLED,
            new Pair(ReservationStatus.COMPENSATION_FAILED, SagaTrigger.COMPENSATION_REPLAYED), ReservationStatus.PAYMENT_FAILED);

    private final ReservationStateMachine machine = new ReservationStateMachine();

    @Test
    void everyLegalMoveGoesWhereTheContractSays() {
        LEGAL.forEach((pair, to) -> assertThat(machine.next(pair.from(), pair.trigger()))
                .as(pair.from() + " + " + pair.trigger()).contains(to));
    }

    @Test
    void everyOtherPairIsRejected() {
        int rejected = 0;
        for (ReservationStatus from : ReservationStatus.values()) {
            for (SagaTrigger trigger : SagaTrigger.values()) {
                if (!LEGAL.containsKey(new Pair(from, trigger))) {
                    assertThat(machine.next(from, trigger)).as(from + " + " + trigger).isEqualTo(Optional.empty());
                    rejected++;
                }
            }
        }
        assertThat(rejected).isEqualTo(ReservationStatus.values().length * SagaTrigger.values().length - LEGAL.size());
    }

    @Test
    void terminalStatusesOnlyLeaveThroughCompensationRecovery() {
        // CONFIRMED, CANCELLED, EXPIRED and REJECTED_NO_SLOT are final: nothing moves them.
        // COMPENSATION_FAILED is final for the saga, but a late SlotReleased or a replay may close it.
        for (ReservationStatus status : ReservationStatus.values()) {
            if (status.isTerminal() && status != ReservationStatus.COMPENSATION_FAILED) {
                for (SagaTrigger trigger : SagaTrigger.values()) {
                    assertThat(machine.next(status, trigger)).as(status + " + " + trigger).isEmpty();
                }
            }
        }
    }

    @Test
    void lateAndDuplicateAnswersCannotMoveTheStateBackwards() {
        assertThat(machine.next(ReservationStatus.SLOT_HELD, SagaTrigger.SLOT_REJECTED)).isEmpty();
        assertThat(machine.next(ReservationStatus.SLOT_HELD, SagaTrigger.SLOT_HELD)).isEmpty();
        assertThat(machine.next(ReservationStatus.CONFIRMED, SagaTrigger.PAYMENT_FAILED)).isEmpty();
        assertThat(machine.next(ReservationStatus.CANCELLED, SagaTrigger.SLOT_RELEASED)).isEmpty();
        assertThat(machine.next(ReservationStatus.EXPIRED, SagaTrigger.PAYMENT_SUCCEEDED)).isEmpty();
    }

    private record Pair(ReservationStatus from, SagaTrigger trigger) {
    }
}
