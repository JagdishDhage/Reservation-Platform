package com.reservationplatform.reservation.saga;

import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.support.TransactionTemplate;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.inbox.IdempotentConsumer;
import com.reservationplatform.common.outbox.OutboxWriter;
import com.reservationplatform.reservation.messaging.Events;
import com.reservationplatform.reservation.messaging.Topics;
import com.reservationplatform.reservation.reservation.ReservationRepository;
import com.reservationplatform.reservation.reservation.ReservationStatus;
import com.reservationplatform.reservation.reservation.ReservationView;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * The saga orchestrator: reservation-service decides every next step (ADR 0005). For each answer
 * from inventory or payment, in ONE transaction:
 * <ol>
 *   <li>inbox: skip the event if it was already processed;</li>
 *   <li>lock the reservation row and ask the state machine what comes next;</li>
 *   <li>write the new status and the next command (outbox), together.</li>
 * </ol>
 * A crash anywhere rolls all of it back, and Kafka redelivers the answer. An answer that is not
 * legal in the current status (late, duplicated, out of order) is ignored and counted.
 *
 * <p>Naive mode ({@code demo.naive.saga-compensation=true}): a failed payment is recorded, but no
 * ReleaseSlot is sent. The seat stays held by nobody: failure mode 5's leak.
 */
public class SagaOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(SagaOrchestrator.class);

    private final IdempotentConsumer inbox;
    private final ReservationRepository reservations;
    private final ReservationStateMachine machine;
    private final Compensation compensation;
    private final OutboxWriter outbox;
    private final TransactionTemplate tx;
    private final boolean naiveSkipCompensation;
    private final Counter ignored;
    private final Counter paidWithoutSeat;

    public SagaOrchestrator(IdempotentConsumer inbox, ReservationRepository reservations,
                            ReservationStateMachine machine, Compensation compensation, OutboxWriter outbox,
                            TransactionTemplate tx, MeterRegistry meters, boolean naiveSkipCompensation) {
        this.inbox = inbox;
        this.reservations = reservations;
        this.machine = machine;
        this.compensation = compensation;
        this.outbox = outbox;
        this.tx = tx;
        this.naiveSkipCompensation = naiveSkipCompensation;
        this.ignored = Counter.builder("saga.transition.ignored")
                .description("Events not legal in the reservation's current status (late or duplicate)")
                .register(meters);
        this.paidWithoutSeat = Counter.builder("saga.paid.without.seat")
                .description("Payments that succeeded after the hold had already expired (need a refund)")
                .register(meters);
    }

    /** @return true if this delivery was processed, false if it was a duplicate. */
    public boolean onEvent(EventEnvelope event, SagaTrigger trigger) {
        return inbox.processOnce(event.eventId(), event.type(), () -> fire(event.aggregateId(), trigger));
    }

    /** A human retries a compensation that gave up. Throws IllegalTransitionException if not COMPENSATION_FAILED. */
    public ReservationStatus replayCompensation(UUID reservationId) {
        return tx.execute(status -> {
            ReservationView reservation = reservations.lockById(reservationId)
                    .orElseThrow(() -> new IllegalArgumentException("No reservation " + reservationId));
            ReservationStatus next = machine.next(reservation.status(), SagaTrigger.COMPENSATION_REPLAYED)
                    .orElseThrow(() -> new IllegalTransitionException(reservationId, reservation.status(),
                            SagaTrigger.COMPENSATION_REPLAYED));
            move(reservation, next);
            return next;
        });
    }

    /**
     * Applies a trigger to a reservation. Must run inside a transaction (the inbox's or the
     * retrier's): the row lock and every write below belong to it.
     */
    void fire(UUID reservationId, SagaTrigger trigger) {
        Optional<ReservationView> found = reservations.lockById(reservationId);
        if (found.isEmpty()) {
            log.warn("{} for unknown reservation {} ignored", trigger, reservationId);
            return;
        }
        ReservationView reservation = found.get();
        Optional<ReservationStatus> next = machine.next(reservation.status(), trigger);
        if (next.isEmpty()) {
            ignore(reservation, trigger);
            return;
        }
        move(reservation, next.get());
    }

    private void move(ReservationView reservation, ReservationStatus next) {
        reservations.transition(reservation.id(), reservation.status(), next);
        enter(reservation, next);
    }

    /** What happens on entering each status: the next command, or the final fact. */
    private void enter(ReservationView r, ReservationStatus status) {
        switch (status) {
            case SLOT_HELD -> outbox.append(Topics.RESERVATION_EVENTS, Events.PAYMENT_REQUESTED, r.id(),
                    new Events.PaymentRequested(r.id(), r.amountCents()));
            case CONFIRMED -> outbox.append(Topics.RESERVATION_EVENTS, Events.RESERVATION_CONFIRMED, r.id(),
                    new Events.ReservationConfirmed(r.id(), r.slotId(), r.userId()));
            case PAYMENT_FAILED -> {
                if (!naiveSkipCompensation) {
                    compensation.start(r.id(), r.slotId());
                }
            }
            case COMPENSATION_FAILED -> {
                compensation.giveUp(r.id(), r.slotId());
                log.error("Compensation for reservation {} gave up; parked on {}. Replay it once inventory is healthy.",
                        r.id(), Topics.RESERVATION_EVENTS_DLQ);
            }
            case CANCELLED, EXPIRED, REJECTED_NO_SLOT -> {
                compensation.finished(r.id());
                outbox.append(Topics.RESERVATION_EVENTS, Events.RESERVATION_CANCELLED, r.id(),
                        new Events.ReservationCancelled(r.id(), r.slotId(), r.userId(), status.name()));
            }
            case PENDING -> throw new IllegalStateException("Nothing moves back to PENDING");
        }
    }

    private void ignore(ReservationView reservation, SagaTrigger trigger) {
        ignored.increment();
        if (trigger == SagaTrigger.PAYMENT_SUCCEEDED && reservation.status() == ReservationStatus.EXPIRED) {
            // The hold expired before the charge came back: the customer paid for a seat that is
            // gone. A real system refunds here; refunds are out of scope (see phase-3-notes).
            paidWithoutSeat.increment();
            log.error("Reservation {} was paid after its hold expired. Needs a refund.", reservation.id());
            return;
        }
        log.info("Ignored {} for reservation {}: not allowed in status {}", trigger, reservation.id(),
                reservation.status());
    }
}
