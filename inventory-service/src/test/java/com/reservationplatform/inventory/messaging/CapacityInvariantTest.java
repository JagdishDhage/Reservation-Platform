package com.reservationplatform.inventory.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.redpanda.RedpandaContainer;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.inventory.InventoryTestcontainers;
import com.reservationplatform.inventory.slot.SlotService;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * THE capacity invariant, under random failures (Phase 3, failure mode 5):
 * <pre>for every slot, at every moment:  available + (holds HELD or CONFIRMED) = capacity</pre>
 * and, once everything settles, every seat that is taken belongs to a CONFIRMED reservation:
 * no seat leaks.
 *
 * <p>The real inventory consumers run against real Postgres and Redpanda. The test plays the
 * orchestrator: for each SlotHeld it randomly confirms, compensates (ReleaseSlot, sometimes
 * duplicated, sometimes retried with a new eventId) or abandons the reservation (no answer at
 * all, so only the expiry job can free the seat). On top of that, 30% of releases fail inside
 * inventory (chaos switch) and are redelivered by Kafka. A sampler thread checks the invariant
 * in one SQL statement, over and over, the whole time.
 *
 * <p>Own context (and containers): it needs the chaos switch, a short hold TTL and the expiry
 * timer on, which the other tests must not see.
 */
@SpringBootTest(properties = {
        "inventory.chaos.release-fail-rate=0.3",
        "inventory.hold.ttl=5s",
        "inventory.hold.expiry.scheduling-enabled=true",
        "inventory.hold.expiry.interval=500ms"})
@Import(InventoryTestcontainers.class)
class CapacityInvariantTest {

    private static final int SLOTS = 3;
    private static final int CAPACITY = 40;
    private static final int RESERVATIONS = 150;

    @Autowired
    SlotService slots;

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    EventEnvelopeCodec codec;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    RedpandaContainer redpanda;

    @Autowired
    MeterRegistry meters;

    private final Map<UUID, UUID> slotByReservation = new ConcurrentHashMap<>();
    private final Set<UUID> answered = ConcurrentHashMap.newKeySet();
    private final Set<UUID> confirmDecisions = ConcurrentHashMap.newKeySet();
    private final AtomicInteger samples = new AtomicInteger();
    private final List<String> violations = new ArrayList<>();
    private final AtomicBoolean running = new AtomicBoolean(true);

    @Test
    void availablePlusTakenSeatsEqualsCapacityAtAllTimesAndNoSeatLeaks() throws InterruptedException {
        List<UUID> slotIds = new ArrayList<>();
        for (int i = 0; i < SLOTS; i++) {
            slotIds.add(slots.create(CAPACITY).id());
        }
        Thread sampler = Thread.ofPlatform().name("invariant-sampler").start(() -> sample(slotIds));
        Thread orchestrator = Thread.ofPlatform().name("fake-orchestrator").start(this::playOrchestrator);

        for (int i = 0; i < RESERVATIONS; i++) {
            UUID reservationId = UUID.randomUUID();
            UUID slotId = slotIds.get(i % SLOTS);
            slotByReservation.put(reservationId, slotId);
            send(event(Events.RESERVATION_REQUESTED, reservationId, new Events.ReservationRequested(reservationId, slotId)));
        }

        // Settled = every request answered, no unpaid hold left (released or expired), every
        // confirmation applied.
        await().atMost(Duration.ofSeconds(90)).pollInterval(Duration.ofMillis(250)).until(() ->
                answered.size() == RESERVATIONS && heldCount(slotIds) == 0 && confirmedCount(slotIds) == confirmDecisions.size());
        running.set(false);
        sampler.join();
        orchestrator.join();

        assertThat(samples.get()).as("invariant samples taken while the saga ran").isGreaterThan(100);
        assertThat(violations).as("moments where available + taken != capacity").isEmpty();
        for (UUID slotId : slotIds) {
            Map<String, Object> row = slotRow(slotId);
            int available = ((Number) row.get("available")).intValue();
            int taken = ((Number) row.get("taken")).intValue();
            int confirmed = ((Number) row.get("confirmed")).intValue();
            assertThat(available + taken).as("final invariant, slot " + slotId).isEqualTo(CAPACITY);
            assertThat(taken).as("every taken seat is a paid one: no leak, slot " + slotId).isEqualTo(confirmed);
        }
        assertThat(meters.counter("inventory.confirm.hold.missing").count()).isZero();
        // The run really went through the failure paths, not just the happy one.
        assertThat(seatsGivenBack("COMPENSATION")).as("seats returned by compensation").isPositive();
        assertThat(seatsGivenBack("EXPIRED")).as("seats returned by the expiry job").isPositive();
    }

    private int seatsGivenBack(String reason) {
        return jdbc.sql("""
                        SELECT count(*) FROM outbox WHERE event_type = 'SlotReleased'
                        AND envelope -> 'payload' ->> 'reason' = :reason
                        AND envelope -> 'payload' ->> 'released' = 'true'
                        """)
                .param("reason", reason).query(Integer.class).single();
    }

    /** Checks the invariant for all slots in ONE statement, so it sees one consistent snapshot. */
    private void sample(List<UUID> slotIds) {
        while (running.get()) {
            for (UUID slotId : slotIds) {
                Map<String, Object> row = slotRow(slotId);
                int available = ((Number) row.get("available")).intValue();
                int taken = ((Number) row.get("taken")).intValue();
                if (available + taken != CAPACITY) {
                    synchronized (violations) {
                        violations.add("slot " + slotId + ": available " + available + " + taken " + taken);
                    }
                }
            }
            samples.incrementAndGet();
        }
    }

    private Map<String, Object> slotRow(UUID slotId) {
        return jdbc.sql("""
                        SELECT s.available,
                               (SELECT count(*) FROM slot_hold h
                                WHERE h.slot_id = s.id AND h.status IN ('HELD', 'CONFIRMED')) AS taken,
                               (SELECT count(*) FROM slot_hold h
                                WHERE h.slot_id = s.id AND h.status = 'CONFIRMED') AS confirmed
                        FROM slot s WHERE s.id = :id
                        """)
                .param("id", slotId).query().singleRow();
    }

    /**
     * Reads inventory's answers and reacts like a flaky orchestrator. A fixed seed makes the mix of
     * decisions repeatable; the timing (and so the interleaving) is not, which is the point.
     */
    private void playOrchestrator() {
        Random random = new Random(7);
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, redpanda.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "fake-orchestrator-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(Topics.INVENTORY_EVENTS));
            while (running.get()) {
                consumer.poll(Duration.ofMillis(100)).forEach(record -> react(codec.fromJson(record.value()), random));
            }
        }
    }

    private void react(EventEnvelope event, Random random) {
        UUID reservationId = event.aggregateId();
        UUID slotId = slotByReservation.get(reservationId);
        if (slotId == null) {
            return;
        }
        switch (event.type()) {
            case Events.SLOT_REJECTED -> answered.add(reservationId);
            case Events.SLOT_HELD -> {
                answered.add(reservationId);
                double roll = random.nextDouble();
                if (roll < 0.60) {
                    confirmDecisions.add(reservationId);
                    sendMaybeTwice(event(Events.RESERVATION_CONFIRMED, reservationId,
                            new Events.ReservationConfirmed(reservationId, slotId)), random);
                } else if (roll < 0.85) {
                    sendMaybeTwice(event(Events.RELEASE_SLOT, reservationId,
                            new Events.ReleaseSlot(reservationId, slotId)), random);
                    if (random.nextDouble() < 0.2) { // the orchestrator's retry: a NEW eventId
                        send(event(Events.RELEASE_SLOT, reservationId, new Events.ReleaseSlot(reservationId, slotId)));
                    }
                }
                // else: abandoned. Nobody pays, nobody releases: only the expiry job can free it.
            }
            default -> {
                // SlotReleased: nothing to do; the DB check above decides when we are done.
            }
        }
    }

    private void sendMaybeTwice(EventEnvelope event, Random random) {
        send(event);
        if (random.nextDouble() < 0.2) {
            send(event); // duplicate delivery: same eventId
        }
    }

    private void send(EventEnvelope event) {
        kafka.send(Topics.RESERVATION_EVENTS, event.aggregateId().toString(), codec.toJson(event)).join();
    }

    private EventEnvelope event(String type, UUID reservationId, Object payload) {
        return EventEnvelope.newEvent(type, reservationId, 1, null, codec.mapper().valueToTree(payload));
    }

    private int heldCount(List<UUID> slotIds) {
        return countHolds(slotIds, "HELD");
    }

    private int confirmedCount(List<UUID> slotIds) {
        return countHolds(slotIds, "CONFIRMED");
    }

    private int countHolds(List<UUID> slotIds, String status) {
        return jdbc.sql("SELECT count(*) FROM slot_hold WHERE slot_id IN (:ids) AND status = :status")
                .param("ids", slotIds).param("status", status).query(Integer.class).single();
    }
}
