package com.reservationplatform.notification.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.notification.NotificationTestcontainers;
import com.reservationplatform.notification.notification.NotificationRepository;

/** Final reservation events in, one notification each, through real Redpanda and Postgres. */
@SpringBootTest
@Import(NotificationTestcontainers.class)
class NotificationFlowTest {

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    EventEnvelopeCodec codec;

    @Autowired
    NotificationRepository notifications;

    @Autowired
    JdbcClient jdbc;

    @Test
    void aConfirmedReservationDelivered5TimesSendsOneEmail() {
        UUID reservationId = UUID.randomUUID();
        EventEnvelope confirmed = envelope(Events.RESERVATION_CONFIRMED, reservationId,
                new Events.ReservationConfirmed(reservationId, UUID.randomUUID(), UUID.randomUUID()));

        for (int i = 0; i < 5; i++) {
            send(confirmed);
        }

        await().atMost(Duration.ofSeconds(20)).until(() -> isProcessed(confirmed.eventId()));
        assertThat(notifications.countFor(reservationId)).isEqualTo(1);
        assertThat(typeOf(reservationId)).isEqualTo("RESERVATION_CONFIRMED");
    }

    @Test
    void aCancelledReservationSendsACancellationEmail() {
        UUID reservationId = UUID.randomUUID();
        send(envelope(Events.RESERVATION_CANCELLED, reservationId,
                new Events.ReservationCancelled(reservationId, UUID.randomUUID(), UUID.randomUUID(), "PAYMENT_FAILED")));

        await().atMost(Duration.ofSeconds(20)).until(() -> notifications.countFor(reservationId) == 1);
        assertThat(typeOf(reservationId)).isEqualTo("RESERVATION_CANCELLED");
    }

    @Test
    void otherEventsOnTheTopicAreIgnored() {
        UUID reservationId = UUID.randomUUID();
        EventEnvelope requested = envelope("ReservationRequested", reservationId, java.util.Map.of("n", 1));
        EventEnvelope confirmed = envelope(Events.RESERVATION_CONFIRMED, reservationId,
                new Events.ReservationConfirmed(reservationId, UUID.randomUUID(), UUID.randomUUID()));

        send(requested);
        send(confirmed); // same key, same partition: handled after the first one

        await().atMost(Duration.ofSeconds(20)).until(() -> isProcessed(confirmed.eventId()));
        assertThat(isProcessed(requested.eventId())).isFalse();
        assertThat(notifications.countFor(reservationId)).isEqualTo(1);
    }

    private EventEnvelope envelope(String type, UUID reservationId, Object payload) {
        return EventEnvelope.newEvent(type, reservationId, 1, null, codec.mapper().valueToTree(payload));
    }

    private void send(EventEnvelope event) {
        kafka.send(Topics.RESERVATION_EVENTS, event.aggregateId().toString(), codec.toJson(event)).join();
    }

    private boolean isProcessed(UUID eventId) {
        return jdbc.sql("SELECT count(*) FROM processed_message WHERE event_id = :id")
                .param("id", eventId).query(Integer.class).single() == 1;
    }

    private String typeOf(UUID reservationId) {
        return jdbc.sql("SELECT type FROM notification WHERE reservation_id = :id")
                .param("id", reservationId).query(String.class).single();
    }
}
