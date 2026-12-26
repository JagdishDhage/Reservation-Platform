package com.reservationplatform.reservation.reservation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.redpanda.RedpandaContainer;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.outbox.OutboxPublisher;
import com.reservationplatform.reservation.ReservationTestcontainers;
import com.reservationplatform.reservation.TopicReader;
import com.reservationplatform.reservation.messaging.Events;
import com.reservationplatform.reservation.messaging.Topics;

/**
 * Failure mode 1, dual write. The naive version loses the event when the process dies between
 * the commit and the send; the outbox version delivers it after the "restart".
 *
 * <p>In these tests the outbox publisher does not run on a schedule (see test
 * application.properties), so "the process died before publishing" is simply "the publisher has
 * not run yet", and "restart" is calling it.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(ReservationTestcontainers.class)
class DualWriteTest {

    @Autowired
    ReservationRepository reservations;

    @Autowired
    TransactionTemplate tx;

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    EventEnvelopeCodec codec;

    @Autowired
    OutboxReservationCreator outboxCreator;

    @Autowired
    OutboxPublisher publisher;

    @Autowired
    RedpandaContainer redpanda;

    @Autowired
    JdbcClient jdbc;

    @Test
    void naiveCrashBetweenCommitAndSendLosesTheEvent() {
        NaiveDualWriteReservationCreator naive = new NaiveDualWriteReservationCreator(reservations, tx, kafka, codec,
                () -> {
                    throw new SimulatedCrashException("after commit, before Kafka send");
                });
        NewReservation request = newReservation();

        assertThatThrownBy(() -> naive.create(request)).isInstanceOf(SimulatedCrashException.class);

        UUID id = reservationIdFor(request.userId());
        assertThat(reservations.findById(id)).as("the database says the reservation exists").isPresent();
        assertThat(eventsFor(id, Duration.ofSeconds(3)))
                .as("...but no ReservationRequested ever reached Kafka: LOST").isEmpty();
    }

    @Test
    void naiveWithoutACrashDoesDeliverWhichIsWhyTheBugHidesInTesting() {
        NaiveDualWriteReservationCreator naive = new NaiveDualWriteReservationCreator(reservations, tx, kafka, codec,
                () -> { });

        ReservationView created = naive.create(newReservation());

        assertThat(eventsFor(created.id(), Duration.ofSeconds(10))).hasSize(1);
    }

    @Test
    void outboxEventSurvivesACrashBeforePublishingAndArrivesAfterRestart() {
        ReservationView created = outboxCreator.create(newReservation());

        // "Crash" here: committed, publisher never ran. The event is safe in the outbox table.
        assertThat(pendingOutboxRows(created.id())).isEqualTo(1);
        assertThat(eventsFor(created.id(), Duration.ofSeconds(2))).isEmpty();

        // "Restart": the publisher runs and finds the committed event.
        publisher.publishPendingBatch();

        List<EventEnvelope> events = eventsFor(created.id(), Duration.ofSeconds(10));
        assertThat(events).hasSize(1);
        assertThat(events.getFirst().type()).isEqualTo(Events.RESERVATION_REQUESTED);
        assertThat(pendingOutboxRows(created.id())).isZero();
    }

    @Test
    void outboxCrashBeforeCommitLeavesNeitherReservationNorEvent() {
        NewReservation request = newReservation();
        // Same key twice: the second insert fails INSIDE the transaction, after the first
        // statement, which is a crash before commit. Nothing of the second attempt may survive.
        outboxCreator.create(request);

        assertThatThrownBy(() -> outboxCreator.create(request)).isInstanceOf(RuntimeException.class);

        assertThat(jdbc.sql("SELECT count(*) FROM reservation WHERE user_id = :u")
                .param("u", request.userId()).query(Integer.class).single()).isEqualTo(1);
        assertThat(jdbc.sql("SELECT count(*) FROM outbox o JOIN reservation r ON r.id = o.aggregate_id "
                        + "WHERE r.user_id = :u")
                .param("u", request.userId()).query(Integer.class).single()).isEqualTo(1);
    }

    private static NewReservation newReservation() {
        return new NewReservation(UUID.randomUUID(), UUID.randomUUID(), 2500, "key-" + UUID.randomUUID());
    }

    private UUID reservationIdFor(UUID userId) {
        return jdbc.sql("SELECT id FROM reservation WHERE user_id = :u").param("u", userId)
                .query(UUID.class).single();
    }

    private int pendingOutboxRows(UUID reservationId) {
        return jdbc.sql("SELECT count(*) FROM outbox WHERE aggregate_id = :id AND published_at IS NULL")
                .param("id", reservationId).query(Integer.class).single();
    }

    private List<EventEnvelope> eventsFor(UUID reservationId, Duration maxWait) {
        return TopicReader.read(redpanda.getBootstrapServers(), Topics.RESERVATION_EVENTS,
                e -> e.aggregateId().equals(reservationId), Integer.MAX_VALUE, maxWait);
    }
}
