package com.reservationplatform.inventory.messaging;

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
import com.reservationplatform.inventory.InventoryTestcontainers;
import com.reservationplatform.inventory.slot.SlotService;

/**
 * Failure mode 7, NAIVE ({@code demo.naive.poison-message=true}): the consumer retries a failing
 * record in place, forever. Own context: the naive error handler must not leak into other tests.
 */
@SpringBootTest(properties = "demo.naive.poison-message=true")
@Import(InventoryTestcontainers.class)
class NaivePoisonMessageTest {

    @Autowired
    SlotService slots;

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    EventEnvelopeCodec codec;

    @Autowired
    PoisonPill poisonPill;

    @Autowired
    JdbcClient jdbc;

    @Test
    void onePoisonMessageBlocksEverythingBehindItOnItsPartition() {
        UUID slotId = slots.create(50).id();
        EventEnvelope poison = requested(slotId);
        poisonPill.poison(poison.eventId());
        send(poison);
        for (int i = 0; i < 10; i++) {
            send(requested(slotId));
        }

        // 5 s is ages for 10 events (the fixed consumer does 100 in about a second).
        await().during(Duration.ofSeconds(5)).atMost(Duration.ofSeconds(6)).until(() -> holds(slotId) == 0);

        // Proof the 10 were blocked, not lost: once the poison stops failing, they all go through.
        poisonPill.cure();
        await().atMost(Duration.ofSeconds(15)).until(() -> holds(slotId) == 11);
        assertThat(holds(slotId)).isEqualTo(11);
    }

    private void send(EventEnvelope event) {
        kafka.send(Topics.RESERVATION_EVENTS, 0, event.aggregateId().toString(), codec.toJson(event)).join();
    }

    private int holds(UUID slotId) {
        return jdbc.sql("SELECT count(*) FROM slot_hold WHERE slot_id = ?").param(slotId).query(Integer.class).single();
    }

    private EventEnvelope requested(UUID slotId) {
        UUID reservationId = UUID.randomUUID();
        return EventEnvelope.newEvent(Events.RESERVATION_REQUESTED, reservationId, 1, null,
                codec.mapper().valueToTree(Map.of(
                        "reservationId", reservationId.toString(), "slotId", slotId.toString(),
                        "userId", UUID.randomUUID().toString(), "amountCents", 2500)));
    }
}
