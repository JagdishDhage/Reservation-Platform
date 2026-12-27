package com.reservationplatform.reservation.reservation;

import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.support.TransactionTemplate;

import com.reservationplatform.common.outbox.OutboxWriter;
import com.reservationplatform.common.tracing.LogFields;
import com.reservationplatform.reservation.messaging.Events;
import com.reservationplatform.reservation.messaging.Topics;

/**
 * THE FIX for failure mode 1 (dual write).
 *
 * <p>The reservation row and the {@code ReservationRequested} outbox row are written in ONE local
 * transaction. There is no moment where one exists without the other:
 * <ul>
 *   <li>Crash before COMMIT: neither exists. The client got no 202, so it retries.</li>
 *   <li>Crash after COMMIT: both exist. The outbox publisher sends the event when the service
 *       (or another replica) runs again. The event is late, never lost.</li>
 * </ul>
 * This method never talks to Kafka.
 */
public class OutboxReservationCreator implements ReservationCreator {

    private static final Logger log = LoggerFactory.getLogger(OutboxReservationCreator.class);

    private final ReservationRepository reservations;
    private final OutboxWriter outbox;
    private final TransactionTemplate tx;

    public OutboxReservationCreator(ReservationRepository reservations, OutboxWriter outbox, TransactionTemplate tx) {
        this.reservations = reservations;
        this.outbox = outbox;
        this.tx = tx;
    }

    @Override
    public ReservationView create(NewReservation reservation) {
        UUID id = UUID.randomUUID();
        try (var ignored = LogFields.reservation(id)) {
            tx.executeWithoutResult(status -> {
                reservations.insertPending(id, reservation);
                outbox.append(Topics.RESERVATION_EVENTS, Events.RESERVATION_REQUESTED, id,
                        new Events.ReservationRequested(id, reservation.slotId(), reservation.userId(),
                                reservation.amountCents()));
            });
            log.info("Reservation {} created (PENDING) for slot {}", id, reservation.slotId());
        }
        return new ReservationView(id, reservation.userId(), reservation.slotId(), reservation.amountCents(),
                ReservationStatus.PENDING);
    }
}
