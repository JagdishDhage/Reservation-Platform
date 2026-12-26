package com.reservationplatform.reservation.saga;

import org.springframework.transaction.support.TransactionTemplate;

import com.reservationplatform.reservation.reservation.ReservationRepository;
import com.reservationplatform.reservation.reservation.ReservationRepository.DueCompensation;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * Finds PAYMENT_FAILED reservations whose ReleaseSlot went unanswered for its backoff time, and
 * either sends it again or, when the attempts are used up, moves the reservation to
 * COMPENSATION_FAILED through the state machine.
 *
 * <p>Why the orchestrator retries, and not inventory's consumer: the orchestrator is the only one
 * who knows the answer never came. The command might have been lost, inventory might be down, or
 * the release might have failed after Kafka gave up redelivering it. Waiting for SlotReleased and
 * asking again covers all three.
 */
public class CompensationRetrier {

    private final ReservationRepository reservations;
    private final Compensation compensation;
    private final SagaOrchestrator orchestrator;
    private final TransactionTemplate tx;
    private final int batchSize;
    private final Counter retries;

    public CompensationRetrier(ReservationRepository reservations, Compensation compensation,
                               SagaOrchestrator orchestrator, TransactionTemplate tx, int batchSize,
                               MeterRegistry meters) {
        this.reservations = reservations;
        this.compensation = compensation;
        this.orchestrator = orchestrator;
        this.tx = tx;
        this.batchSize = batchSize;
        this.retries = Counter.builder("saga.compensation.retries")
                .description("ReleaseSlot commands sent again because no SlotReleased came back in time")
                .register(meters);
    }

    /** One batch, one transaction. Returns how many reservations it handled. */
    public int retryDueBatch() {
        Integer handled = tx.execute(status -> {
            var due = reservations.lockDueCompensations(batchSize);
            for (DueCompensation reservation : due) {
                if (compensation.exhausted(reservation.attempts())) {
                    orchestrator.fire(reservation.reservationId(), SagaTrigger.COMPENSATION_EXHAUSTED);
                } else {
                    compensation.retry(reservation.reservationId(), reservation.slotId(), reservation.attempts());
                    retries.increment();
                }
            }
            return due.size();
        });
        return handled == null ? 0 : handled;
    }
}
