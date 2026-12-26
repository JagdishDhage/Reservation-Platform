package com.reservationplatform.inventory.messaging;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.redpanda.RedpandaContainer;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.inventory.InventoryTestcontainers;
import com.reservationplatform.inventory.TopicReader;
import com.reservationplatform.inventory.slot.SlotService;
import com.reservationplatform.inventory.slot.SlotView;

/**
 * The event flow through real Redpanda: ReservationRequested in, hold a seat, SlotHeld or
 * SlotRejected out (via the outbox publisher, which runs on its schedule in these tests).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(InventoryTestcontainers.class)
class ReservationRequestedFlowTest {

    @Autowired
    SlotService slots;

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    EventEnvelopeCodec codec;

    @Autowired
    RedpandaContainer redpanda;

    @Test
    void aSeatIsHeldAndSlotHeldIsPublished() {
        SlotView slot = slots.create(1);
        UUID reservationId = UUID.randomUUID();

        send(requested(reservationId, slot.id()));

        EventEnvelope answer = awaitAnswer(reservationId);
        assertThat(answer.type()).isEqualTo(Events.SLOT_HELD);
        assertThat(slots.get(slot.id()).activeHolds()).isEqualTo(1);
    }

    @Test
    void aSoldOutSlotAnswersSlotRejectedNoSlot() {
        SlotView slot = slots.create(1);
        UUID first = UUID.randomUUID();
        UUID second = UUID.randomUUID();
        send(requested(first, slot.id()));
        awaitAnswer(first);

        send(requested(second, slot.id()));

        EventEnvelope answer = awaitAnswer(second);
        assertThat(answer.type()).isEqualTo(Events.SLOT_REJECTED);
        assertThat(answer.payload().get("reason").asString()).isEqualTo("NO_SLOT");
        assertThat(slots.get(slot.id()).activeHolds()).as("the rejected attempt left no hold").isEqualTo(1);
    }

    @Test
    void anUnknownSlotAnswersSlotRejectedSlotNotFound() {
        UUID reservationId = UUID.randomUUID();

        send(requested(reservationId, UUID.randomUUID()));

        EventEnvelope answer = awaitAnswer(reservationId);
        assertThat(answer.type()).isEqualTo(Events.SLOT_REJECTED);
        assertThat(answer.payload().get("reason").asString()).isEqualTo("SLOT_NOT_FOUND");
    }

    private EventEnvelope requested(UUID reservationId, UUID slotId) {
        return EventEnvelope.newEvent(Events.RESERVATION_REQUESTED, reservationId, 1, null,
                codec.mapper().valueToTree(Map.of(
                        "reservationId", reservationId.toString(), "slotId", slotId.toString(),
                        "userId", UUID.randomUUID().toString(), "amountCents", 2500)));
    }

    private void send(EventEnvelope event) {
        kafka.send(Topics.RESERVATION_EVENTS, event.aggregateId().toString(), codec.toJson(event)).join();
    }

    private EventEnvelope awaitAnswer(UUID reservationId) {
        List<EventEnvelope> answers = TopicReader.read(redpanda.getBootstrapServers(), Topics.INVENTORY_EVENTS,
                e -> e.aggregateId().equals(reservationId), 1, Duration.ofSeconds(20));
        assertThat(answers).as("an answer for reservation " + reservationId).hasSize(1);
        return answers.getFirst();
    }
}
