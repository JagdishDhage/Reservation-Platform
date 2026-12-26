package com.reservationplatform.reservation.reservation;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.reservation.messaging.Events;
import com.reservationplatform.reservation.messaging.Topics;

/**
 * NAIVE, DELIBERATELY BROKEN (failure mode 1, dual write). Enabled only with
 * {@code demo.naive.dual-write=true}.
 *
 * <pre>
 *   save reservation   -- COMMIT. The database now says "PENDING".
 *   ...                -- the process dies here (deploy, OOM kill, crash, power loss)
 *   kafka.send(event)  -- never runs. Inventory never hears about it.
 * </pre>
 * Two systems (Postgres and Kafka), no shared transaction. Whatever order you pick, a crash in
 * between leaves them disagreeing. Here: a reservation stuck in PENDING forever, and nobody is
 * told. Reversing the order (send, then save) is no better: then a rolled-back save leaves an
 * event about a reservation that does not exist.
 */
public class NaiveDualWriteReservationCreator implements ReservationCreator {

    private static final Duration SEND_TIMEOUT = Duration.ofSeconds(10);

    private final ReservationRepository reservations;
    private final TransactionTemplate tx;
    private final KafkaTemplate<String, String> kafka;
    private final EventEnvelopeCodec codec;
    private final Runnable afterCommitBeforePublish;

    /**
     * @param afterCommitBeforePublish the failpoint between the two writes. It may throw
     *        {@link SimulatedCrashException} to model the process dying exactly there.
     */
    public NaiveDualWriteReservationCreator(ReservationRepository reservations, TransactionTemplate tx,
                                            KafkaTemplate<String, String> kafka, EventEnvelopeCodec codec,
                                            Runnable afterCommitBeforePublish) {
        this.reservations = reservations;
        this.tx = tx;
        this.kafka = kafka;
        this.codec = codec;
        this.afterCommitBeforePublish = afterCommitBeforePublish;
    }

    @Override
    public ReservationView create(NewReservation reservation) {
        UUID id = UUID.randomUUID();
        // Write 1: Postgres. Committed when this line returns.
        tx.executeWithoutResult(status -> reservations.insertPending(id, reservation));

        afterCommitBeforePublish.run();

        // Write 2: Kafka. Separate system, separate "transaction".
        EventEnvelope event = EventEnvelope.newEvent(Events.RESERVATION_REQUESTED, id, 1, null,
                codec.mapper().valueToTree(new Events.ReservationRequested(
                        id, reservation.slotId(), reservation.userId(), reservation.amountCents())));
        try {
            kafka.send(Topics.RESERVATION_EVENTS, id.toString(), codec.toJson(event))
                    .get(SEND_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while publishing " + id, e);
        } catch (ExecutionException | TimeoutException e) {
            // Even without a crash: the row is committed, the send failed, the event is lost.
            throw new IllegalStateException("Reservation " + id + " saved but event not published", e);
        }
        return new ReservationView(id, reservation.userId(), reservation.slotId(), reservation.amountCents(),
                ReservationStatus.PENDING);
    }
}
