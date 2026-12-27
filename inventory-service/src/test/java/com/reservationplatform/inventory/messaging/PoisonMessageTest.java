package com.reservationplatform.inventory.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.redpanda.RedpandaContainer;

import com.reservationplatform.common.deadletter.DeadLetterHeaders;
import com.reservationplatform.common.deadletter.DlqReplayer;
import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.event.EventSerializationException;
import com.reservationplatform.inventory.InventoryTestcontainers;
import com.reservationplatform.inventory.messaging.PoisonPill.SimulatedPoisonException;
import com.reservationplatform.inventory.slot.SlotService;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * Failure mode 7, FIXED: bounded retries via reservation.events.retry, then reservation.events.dlq.
 * Real Redpanda and Postgres; the real inventory consumer.
 */
@SpringBootTest
@Import(InventoryTestcontainers.class)
class PoisonMessageTest {

    private static final String DLQ = "reservation.events.dlq";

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

    @Autowired
    RedpandaContainer redpanda;

    @Autowired
    MeterRegistry meters;

    @AfterEach
    void cure() {
        poisonPill.cure();
    }

    /**
     * All 101 records go to ONE partition, the poison in the middle: exactly the case where a
     * blocking consumer would stall the 50 records behind it.
     */
    @Test
    void hundredGoodAndOnePoisonGiveHundredHoldsAndOneParkedRecordThenReplayHeals() {
        UUID slotId = slots.create(200).id();
        List<EventEnvelope> events = new ArrayList<>();
        for (int i = 0; i < 101; i++) {
            events.add(requested(UUID.randomUUID(), slotId));
        }
        EventEnvelope poison = events.get(50);
        poisonPill.poison(poison.eventId());

        events.forEach(e -> kafka.send(Topics.RESERVATION_EVENTS, 0, e.aggregateId().toString(), codec.toJson(e)).join());

        await().atMost(Duration.ofSeconds(30)).until(() -> holds(slotId) == 100);
        ConsumerRecord<String, String> parked = parkedRecord(poison.eventId().toString());
        assertThat(parked.value()).as("original payload, unchanged").isEqualTo(codec.toJson(poison));
        assertThat(parked.key()).isEqualTo(poison.aggregateId().toString());
        assertThat(header(parked, DeadLetterHeaders.ATTEMPTS)).isEqualTo("4");
        assertThat(header(parked, DeadLetterHeaders.ERROR_CLASS)).isEqualTo(SimulatedPoisonException.class.getName());
        assertThat(header(parked, DeadLetterHeaders.ORIGINAL_TOPIC)).isEqualTo(Topics.RESERVATION_EVENTS);
        assertThat(header(parked, DeadLetterHeaders.FAILED_GROUP)).isEqualTo("inventory-service");
        assertThat(holds(slotId)).as("the poison changed nothing").isEqualTo(100);
        await().atMost(Duration.ofSeconds(15)).until(() -> meters.get("messaging.dlq.depth").tag("topic", DLQ)
                .gauge().value() >= 1);

        // "The fix is deployed", then the operator replays exactly that record.
        poisonPill.cure();
        List<DlqReplayer.Line> lines = new DlqReplayer(redpanda.getBootstrapServers()).replay(DLQ,
                new DlqReplayer.Selection(Set.of(poison.eventId().toString()), null, false), false, line -> { });

        assertThat(lines).filteredOn(l -> l.action().startsWith("replayed")).hasSize(1);
        await().atMost(Duration.ofSeconds(15)).until(() -> holds(slotId) == 101);
    }

    @Test
    void dryRunReplaysNothing() {
        UUID slotId = slots.create(5).id();
        EventEnvelope poison = requested(UUID.randomUUID(), slotId);
        poisonPill.poison(poison.eventId());
        kafka.send(Topics.RESERVATION_EVENTS, poison.aggregateId().toString(), codec.toJson(poison)).join();
        parkedRecord(poison.eventId().toString());
        poisonPill.cure();

        List<DlqReplayer.Line> lines = new DlqReplayer(redpanda.getBootstrapServers()).replay(DLQ,
                new DlqReplayer.Selection(Set.of(poison.eventId().toString()), null, false), true, line -> { });

        assertThat(lines).filteredOn(l -> l.eventId().equals(poison.eventId().toString()))
                .singleElement().extracting(DlqReplayer.Line::action).asString().startsWith("would replay");
        assertThat(holds(slotId)).isZero();
    }

    /** Retrying cannot help a message that does not parse, so it is parked at once. */
    @Test
    void aMalformedMessageIsParkedAtOnceWithoutRetries() {
        String key = UUID.randomUUID().toString();
        String garbage = "this is not an event envelope " + key;

        kafka.send(Topics.RESERVATION_EVENTS, key, garbage).join();

        List<ConsumerRecord<String, String>> parked = RawTopicReader.read(redpanda.getBootstrapServers(), DLQ,
                r -> garbage.equals(r.value()), 1, Duration.ofSeconds(20));
        assertThat(parked).hasSize(1);
        assertThat(header(parked.getFirst(), DeadLetterHeaders.ATTEMPTS)).isEqualTo("1");
        assertThat(header(parked.getFirst(), DeadLetterHeaders.ERROR_CLASS))
                .isEqualTo(EventSerializationException.class.getName());
    }

    private ConsumerRecord<String, String> parkedRecord(String eventId) {
        List<ConsumerRecord<String, String>> parked = RawTopicReader.read(redpanda.getBootstrapServers(), DLQ,
                r -> r.value() != null && r.value().contains(eventId), 1, Duration.ofSeconds(30));
        assertThat(parked).as("event " + eventId + " on the DLQ").hasSize(1);
        return parked.getFirst();
    }

    private int holds(UUID slotId) {
        return jdbc.sql("SELECT count(*) FROM slot_hold WHERE slot_id = ?").param(slotId).query(Integer.class).single();
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        return DeadLetterHeaders.text(record.headers(), name);
    }

    private EventEnvelope requested(UUID reservationId, UUID slotId) {
        return EventEnvelope.newEvent(Events.RESERVATION_REQUESTED, reservationId, 1, null,
                codec.mapper().valueToTree(Map.of(
                        "reservationId", reservationId.toString(), "slotId", slotId.toString(),
                        "userId", UUID.randomUUID().toString(), "amountCents", 2500)));
    }
}
