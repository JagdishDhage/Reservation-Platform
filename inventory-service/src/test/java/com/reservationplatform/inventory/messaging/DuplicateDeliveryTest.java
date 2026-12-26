package com.reservationplatform.inventory.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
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
import com.reservationplatform.common.inbox.IdempotentConsumer;
import com.reservationplatform.inventory.InventoryTestcontainers;
import com.reservationplatform.inventory.slot.SlotService;
import com.reservationplatform.inventory.slot.SlotView;

/**
 * Failure mode 3, duplicate delivery. Kafka delivers at least once; the inbox turns that into
 * exactly one effect.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(InventoryTestcontainers.class)
class DuplicateDeliveryTest {

    @Autowired
    SlotService slots;

    @Autowired
    ReservationRequestedHandler handler;

    @Autowired
    IdempotentConsumer inbox;

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    EventEnvelopeCodec codec;

    @Autowired
    JdbcClient jdbc;

    @Test
    void theSameEventPublished100TimesThroughKafkaHasOneEffect() {
        SlotView slot = slots.create(5);
        EventEnvelope event = requested(UUID.randomUUID(), slot.id());
        // A different event on the SAME partition (same key), sent last: once it is processed,
        // all 100 copies before it have been consumed too.
        EventEnvelope marker = requested(event.aggregateId(), slots.create(1).id());

        for (int i = 0; i < 100; i++) {
            send(event);
        }
        send(marker);
        await().atMost(Duration.ofSeconds(30)).until(() -> processed(marker.eventId()));

        assertThat(slots.get(slot.id()).activeHolds()).isEqualTo(1);
        assertThat(slots.get(slot.id()).available()).isEqualTo(4);
        assertThat(answersFor(event.aggregateId(), Events.SLOT_HELD))
                .as("one SlotHeld for the event (+1 for the marker's ALREADY_HELD answer)").isEqualTo(2);
    }

    @Test
    void naiveConsumerAppliesEveryCopyAndEmits100Answers() {
        SlotView slot = slots.create(5);
        EventEnvelope event = requested(UUID.randomUUID(), slot.id());

        for (int i = 0; i < 100; i++) {
            handler.handleNaively(event);
        }

        // The seat itself is safe: slot_hold's primary key turns copies 2..100 into ALREADY_HELD.
        assertThat(slots.get(slot.id()).activeHolds()).isEqualTo(1);
        // But every copy told reservation-service "SlotHeld" again: 100 events downstream.
        assertThat(answersFor(event.aggregateId(), Events.SLOT_HELD)).isEqualTo(100);
    }

    @Test
    void fixedConsumerCalled100TimesEmitsOneAnswer() {
        SlotView slot = slots.create(5);
        EventEnvelope event = requested(UUID.randomUUID(), slot.id());

        int applied = 0;
        for (int i = 0; i < 100; i++) {
            if (handler.handle(event)) {
                applied++;
            }
        }

        assertThat(applied).isEqualTo(1);
        assertThat(slots.get(slot.id()).activeHolds()).isEqualTo(1);
        assertThat(answersFor(event.aggregateId(), Events.SLOT_HELD)).isEqualTo(1);
    }

    @Test
    void crashBeforeCommitThenRedeliveryHasOneEffect() {
        SlotView slot = slots.create(5);
        EventEnvelope event = requested(UUID.randomUUID(), slot.id());

        // Delivery 1: the hold and the answer are written, then the consumer dies before COMMIT.
        assertThatThrownBy(() -> inbox.processOnce(event.eventId(), event.type(), () -> {
            handler.handleNaively(event); // joins the inbox transaction
            throw new IllegalStateException("simulated crash before commit");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(slots.get(slot.id()).activeHolds()).as("everything rolled back").isZero();

        // Kafka redelivers (offset never committed): applied once. A further copy is skipped.
        assertThat(handler.handle(event)).isTrue();
        assertThat(handler.handle(event)).isFalse();

        assertThat(slots.get(slot.id()).activeHolds()).isEqualTo(1);
        assertThat(answersFor(event.aggregateId(), Events.SLOT_HELD)).isEqualTo(1);
    }

    private EventEnvelope requested(UUID reservationId, UUID slotId) {
        return EventEnvelope.newEvent(Events.RESERVATION_REQUESTED, reservationId, 1, null,
                codec.mapper().valueToTree(Map.of("reservationId", reservationId.toString(),
                        "slotId", slotId.toString())));
    }

    private void send(EventEnvelope event) {
        kafka.send(Topics.RESERVATION_EVENTS, event.aggregateId().toString(), codec.toJson(event)).join();
    }

    private boolean processed(UUID eventId) {
        return jdbc.sql("SELECT EXISTS (SELECT 1 FROM processed_message WHERE event_id = :id)")
                .param("id", eventId).query(Boolean.class).single();
    }

    /** Answers inventory wrote to its outbox for this reservation (what it told the world). */
    private int answersFor(UUID reservationId, String type) {
        return jdbc.sql("SELECT count(*) FROM outbox WHERE aggregate_id = :id AND event_type = :type")
                .param("id", reservationId).param("type", type).query(Integer.class).single();
    }
}
