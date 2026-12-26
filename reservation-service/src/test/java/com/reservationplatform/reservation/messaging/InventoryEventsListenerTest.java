package com.reservationplatform.reservation.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.reservation.ReservationTestcontainers;
import com.reservationplatform.reservation.reservation.NewReservation;
import com.reservationplatform.reservation.reservation.OutboxReservationCreator;
import com.reservationplatform.reservation.reservation.ReservationRepository;
import com.reservationplatform.reservation.reservation.ReservationStatus;
import com.reservationplatform.reservation.reservation.ReservationView;

/** Inventory's answers, delivered through real Redpanda, move the reservation's status. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(ReservationTestcontainers.class)
class InventoryEventsListenerTest {

    @Autowired
    OutboxReservationCreator creator;

    @Autowired
    ReservationRepository reservations;

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    EventEnvelopeCodec codec;

    @Autowired
    JdbcClient jdbc;

    @Test
    void slotHeldMovesPendingToSlotHeld() {
        ReservationView created = creator.create(newReservation());

        send(event(Events.SLOT_HELD, created.id()));

        awaitStatus(created.id(), ReservationStatus.SLOT_HELD);
    }

    @Test
    void slotRejectedMovesPendingToRejectedNoSlot() {
        ReservationView created = creator.create(newReservation());

        send(event(Events.SLOT_REJECTED, created.id()));

        awaitStatus(created.id(), ReservationStatus.REJECTED_NO_SLOT);
    }

    @Test
    void the_same_SlotHeld_delivered_100_times_is_processed_once_and_a_late_rejection_cannot_undo_it() {
        ReservationView created = creator.create(newReservation());
        EventEnvelope held = event(Events.SLOT_HELD, created.id());
        EventEnvelope lateRejection = event(Events.SLOT_REJECTED, created.id());

        for (int i = 0; i < 100; i++) {
            send(held);
        }
        // Same key (reservationId) = same partition, so this is consumed after all 100 copies.
        send(lateRejection);
        await().atMost(Duration.ofSeconds(20)).until(() -> isProcessed(lateRejection.eventId()));

        assertThat(isProcessed(held.eventId())).isTrue();
        assertThat(reservations.findById(created.id()).orElseThrow().status()).isEqualTo(ReservationStatus.SLOT_HELD);
        assertThat(jdbc.sql("SELECT version FROM reservation WHERE id = :id").param("id", created.id())
                .query(Long.class).single()).as("exactly one status change").isEqualTo(1L);
    }

    private boolean isProcessed(UUID eventId) {
        return jdbc.sql("SELECT EXISTS (SELECT 1 FROM processed_message WHERE event_id = :id)")
                .param("id", eventId).query(Boolean.class).single();
    }

    private void send(EventEnvelope event) {
        kafka.send(Topics.INVENTORY_EVENTS, event.aggregateId().toString(), codec.toJson(event)).join();
    }

    private EventEnvelope event(String type, UUID reservationId) {
        return EventEnvelope.newEvent(type, reservationId, 1, null,
                codec.mapper().valueToTree(Map.of("reservationId", reservationId.toString())));
    }

    private void awaitStatus(UUID id, ReservationStatus expected) {
        await().atMost(Duration.ofSeconds(20))
                .until(() -> reservations.findById(id).orElseThrow().status() == expected);
    }

    private static NewReservation newReservation() {
        return new NewReservation(UUID.randomUUID(), UUID.randomUUID(), 2500, "key-" + UUID.randomUUID());
    }
}
