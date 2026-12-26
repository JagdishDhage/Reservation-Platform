package com.reservationplatform.reservation.saga;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.inbox.IdempotentConsumer;
import com.reservationplatform.common.outbox.OutboxWriter;
import com.reservationplatform.reservation.ReservationTestcontainers;
import com.reservationplatform.reservation.messaging.Events;
import com.reservationplatform.reservation.messaging.Topics;
import com.reservationplatform.reservation.reservation.NewReservation;
import com.reservationplatform.reservation.reservation.OutboxReservationCreator;
import com.reservationplatform.reservation.reservation.ReservationRepository;
import com.reservationplatform.reservation.reservation.ReservationStatus;
import com.reservationplatform.reservation.reservation.ReservationView;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * The orchestrator, driven through real Redpanda: answers go in on inventory.events and
 * payment.events, and we check the status and the commands it wrote to its outbox. (The outbox
 * publisher is off in these tests, so the outbox table is exactly "what it decided to send".)
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(ReservationTestcontainers.class)
class SagaFlowTest {

    @Autowired
    OutboxReservationCreator creator;

    @Autowired
    ReservationRepository reservations;

    @Autowired
    CompensationRetrier retrier;

    @Autowired
    Compensation compensation;

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    EventEnvelopeCodec codec;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    MeterRegistry meters;

    @Autowired
    IdempotentConsumer inbox;

    @Autowired
    OutboxWriter outbox;

    @Autowired
    TransactionTemplate tx;

    @Autowired
    ReservationStateMachine machine;

    @Value("${local.server.port}")
    int port;

    @Value("${saga.compensation.max-attempts}")
    int maxAttempts;

    @Test
    void happyPath_slotHeldRequestsPayment_paymentSucceededConfirms() {
        ReservationView r = creator.create(newReservation());

        answer(Topics.INVENTORY_EVENTS, Events.SLOT_HELD, r.id());
        awaitStatus(r.id(), ReservationStatus.SLOT_HELD);
        assertThat(commands(r.id())).containsExactly(Events.RESERVATION_REQUESTED, Events.PAYMENT_REQUESTED);

        answer(Topics.PAYMENT_EVENTS, Events.PAYMENT_SUCCEEDED, r.id());
        awaitStatus(r.id(), ReservationStatus.CONFIRMED);
        assertThat(commands(r.id())).endsWith(Events.RESERVATION_CONFIRMED);
    }

    @Test
    void noSeat_slotRejectedEndsInRejectedNoSlotAndAnnouncesTheCancellation() {
        ReservationView r = creator.create(newReservation());

        answer(Topics.INVENTORY_EVENTS, Events.SLOT_REJECTED, r.id());

        awaitStatus(r.id(), ReservationStatus.REJECTED_NO_SLOT);
        assertThat(commands(r.id())).containsExactly(Events.RESERVATION_REQUESTED, Events.RESERVATION_CANCELLED);
    }

    @Test
    void theSameSlotHeld100TimesRequestsPaymentOnceAndALateRejectionCannotUndoIt() {
        ReservationView r = creator.create(newReservation());
        EventEnvelope held = event(Events.SLOT_HELD, r.id());
        EventEnvelope lateRejection = event(Events.SLOT_REJECTED, r.id());

        for (int i = 0; i < 100; i++) {
            send(Topics.INVENTORY_EVENTS, held);
        }
        // Same key (reservationId) = same partition, so this is consumed after all 100 copies.
        send(Topics.INVENTORY_EVENTS, lateRejection);
        await().atMost(Duration.ofSeconds(20)).until(() -> isProcessed(lateRejection.eventId()));

        assertThat(reservations.findById(r.id()).orElseThrow().status()).isEqualTo(ReservationStatus.SLOT_HELD);
        assertThat(version(r.id())).as("exactly one status change").isEqualTo(1L);
        assertThat(commands(r.id())).containsExactly(Events.RESERVATION_REQUESTED, Events.PAYMENT_REQUESTED);
    }

    @Test
    void compensation_paymentFailedReleasesTheSeat_slotReleasedCancels() {
        ReservationView r = heldReservation();

        answer(Topics.PAYMENT_EVENTS, Events.PAYMENT_FAILED, r.id());
        awaitStatus(r.id(), ReservationStatus.PAYMENT_FAILED);
        assertThat(commands(r.id())).endsWith(Events.RELEASE_SLOT);

        answer(Topics.INVENTORY_EVENTS, Events.SLOT_RELEASED, r.id());
        awaitStatus(r.id(), ReservationStatus.CANCELLED);
        assertThat(commands(r.id())).endsWith(Events.RELEASE_SLOT, Events.RESERVATION_CANCELLED);
        assertThat(retryScheduled(r.id())).as("no retry left scheduled").isFalse();
    }

    /** The test the Phase 3 prompt asks for: release is forced to fail, check the end state. */
    @Test
    void failedCompensation_retriesWithExponentialBackoffThenParksOnTheDlqAndAReplayFinishesIt() throws Exception {
        ReservationView r = heldReservation();
        answer(Topics.PAYMENT_EVENTS, Events.PAYMENT_FAILED, r.id());
        awaitStatus(r.id(), ReservationStatus.PAYMENT_FAILED);

        // Inventory never answers: every ReleaseSlot "fails". Run the retrier like its timer would.
        await().atMost(Duration.ofSeconds(15)).pollInterval(Duration.ofMillis(20)).until(() -> {
            retrier.retryDueBatch();
            return status(r.id()) == ReservationStatus.COMPENSATION_FAILED;
        });

        List<OffsetDateTime> sent = releaseSlotTimes(r.id());
        assertThat(sent).as("ReleaseSlot attempts").hasSize(maxAttempts);
        for (int attempt = 1; attempt < sent.size(); attempt++) {
            Duration gap = Duration.between(sent.get(attempt - 1), sent.get(attempt));
            assertThat(gap).as("wait after attempt " + attempt).isGreaterThanOrEqualTo(compensation.backoff(attempt));
        }
        Map<String, Object> parked = jdbc.sql("""
                        SELECT envelope ->> 'type' AS type, envelope -> 'payload' ->> 'attempts' AS attempts
                        FROM outbox WHERE aggregate_id = :id AND topic = :dlq
                        """)
                .param("id", r.id()).param("dlq", Topics.RESERVATION_EVENTS_DLQ).query().singleRow();
        assertThat(parked).containsEntry("type", Events.RELEASE_SLOT).containsEntry("attempts", String.valueOf(maxAttempts));

        // A human fixed inventory and replays: one more ReleaseSlot, and this time it is answered.
        HttpResponse<String> replay = post("/reservations/" + r.id() + "/compensation/replay");
        assertThat(replay.statusCode()).isEqualTo(200);
        assertThat(status(r.id())).isEqualTo(ReservationStatus.PAYMENT_FAILED);
        assertThat(releaseSlotTimes(r.id())).hasSize(maxAttempts + 1);

        answer(Topics.INVENTORY_EVENTS, Events.SLOT_RELEASED, r.id());
        awaitStatus(r.id(), ReservationStatus.CANCELLED);
    }

    @Test
    void aLateSlotReleasedClosesACompensationFailedReservation() {
        ReservationView r = heldReservation();
        answer(Topics.PAYMENT_EVENTS, Events.PAYMENT_FAILED, r.id());
        awaitStatus(r.id(), ReservationStatus.PAYMENT_FAILED);
        await().atMost(Duration.ofSeconds(15)).pollInterval(Duration.ofMillis(20)).until(() -> {
            retrier.retryDueBatch();
            return status(r.id()) == ReservationStatus.COMPENSATION_FAILED;
        });

        // e.g. the hold-expiry job in inventory released the seat after all
        answer(Topics.INVENTORY_EVENTS, Events.SLOT_RELEASED, r.id());

        awaitStatus(r.id(), ReservationStatus.CANCELLED);
    }

    @Test
    void replayIsRefusedWith409UnlessCompensationFailed() throws Exception {
        ReservationView r = heldReservation();

        HttpResponse<String> replay = post("/reservations/" + r.id() + "/compensation/replay");

        assertThat(replay.statusCode()).isEqualTo(409);
        assertThat(status(r.id())).isEqualTo(ReservationStatus.SLOT_HELD);
    }

    @Test
    void anExpiredHoldEndsInExpiredAndALatePaymentIsFlaggedForRefund() {
        ReservationView r = heldReservation();
        double flaggedBefore = meters.counter("saga.paid.without.seat").count();

        answer(Topics.INVENTORY_EVENTS, Events.SLOT_RELEASED, r.id()); // the hold timed out first
        awaitStatus(r.id(), ReservationStatus.EXPIRED);
        EventEnvelope latePayment = event(Events.PAYMENT_SUCCEEDED, r.id());
        send(Topics.PAYMENT_EVENTS, latePayment);
        await().atMost(Duration.ofSeconds(20)).until(() -> isProcessed(latePayment.eventId()));

        assertThat(status(r.id())).isEqualTo(ReservationStatus.EXPIRED);
        assertThat(meters.counter("saga.paid.without.seat").count() - flaggedBefore).isEqualTo(1.0);
        assertThat(commands(r.id())).endsWith(Events.RESERVATION_CANCELLED);
    }

    @Test
    void naive_aFailedPaymentIsRecordedButTheSeatIsNeverReleased() {
        SagaOrchestrator naive = new SagaOrchestrator(inbox, reservations, machine, compensation, outbox, tx, meters, true);
        ReservationView r = creator.create(newReservation());

        naive.onEvent(event(Events.SLOT_HELD, r.id()), SagaTrigger.SLOT_HELD);
        naive.onEvent(event(Events.PAYMENT_FAILED, r.id()), SagaTrigger.PAYMENT_FAILED);

        assertThat(status(r.id())).isEqualTo(ReservationStatus.PAYMENT_FAILED);
        assertThat(commands(r.id())).doesNotContain(Events.RELEASE_SLOT);
        assertThat(retryScheduled(r.id())).as("nothing will ever retry it").isFalse();
    }

    private ReservationView heldReservation() {
        ReservationView r = creator.create(newReservation());
        answer(Topics.INVENTORY_EVENTS, Events.SLOT_HELD, r.id());
        awaitStatus(r.id(), ReservationStatus.SLOT_HELD);
        return r;
    }

    private void answer(String topic, String type, UUID reservationId) {
        send(topic, event(type, reservationId));
    }

    private void send(String topic, EventEnvelope event) {
        kafka.send(topic, event.aggregateId().toString(), codec.toJson(event)).join();
    }

    private EventEnvelope event(String type, UUID reservationId) {
        return EventEnvelope.newEvent(type, reservationId, 1, null,
                codec.mapper().valueToTree(Map.of("reservationId", reservationId.toString())));
    }

    /** Event types this reservation's saga wrote to the outbox, in order (reservation.events only). */
    private List<String> commands(UUID reservationId) {
        return jdbc.sql("SELECT event_type FROM outbox WHERE aggregate_id = :id AND topic = :topic ORDER BY seq")
                .param("id", reservationId).param("topic", Topics.RESERVATION_EVENTS).query(String.class).list();
    }

    private List<OffsetDateTime> releaseSlotTimes(UUID reservationId) {
        return jdbc.sql("""
                        SELECT created_at FROM outbox
                        WHERE aggregate_id = :id AND topic = :topic AND event_type = :type ORDER BY seq
                        """)
                .param("id", reservationId).param("topic", Topics.RESERVATION_EVENTS)
                .param("type", Events.RELEASE_SLOT).query(OffsetDateTime.class).list();
    }

    private ReservationStatus status(UUID id) {
        return reservations.findById(id).orElseThrow().status();
    }

    private void awaitStatus(UUID id, ReservationStatus expected) {
        await().atMost(Duration.ofSeconds(20)).until(() -> status(id) == expected);
    }

    private long version(UUID id) {
        return jdbc.sql("SELECT version FROM reservation WHERE id = :id").param("id", id).query(Long.class).single();
    }

    private boolean retryScheduled(UUID id) {
        return jdbc.sql("SELECT next_compensation_at IS NOT NULL FROM reservation WHERE id = :id")
                .param("id", id).query(Boolean.class).single();
    }

    private boolean isProcessed(UUID eventId) {
        return jdbc.sql("SELECT EXISTS (SELECT 1 FROM processed_message WHERE event_id = :id)")
                .param("id", eventId).query(Boolean.class).single();
    }

    private HttpResponse<String> post(String path) throws Exception {
        return HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                        .POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private static NewReservation newReservation() {
        return new NewReservation(UUID.randomUUID(), UUID.randomUUID(), 2500, "key-" + UUID.randomUUID());
    }
}
