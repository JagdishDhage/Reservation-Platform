package com.reservationplatform.reservation.saga;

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
import com.reservationplatform.reservation.ReservationTestcontainers;
import com.reservationplatform.reservation.messaging.Events;
import com.reservationplatform.reservation.messaging.Topics;
import com.reservationplatform.reservation.reservation.NewReservation;
import com.reservationplatform.reservation.reservation.OutboxReservationCreator;
import com.reservationplatform.reservation.reservation.ReservationStatus;

/**
 * THE saga invariant, under random failures (Phase 3, failure mode 5): every reservation ends in
 * exactly one terminal state, announced by exactly one final event, and the seats inventory still
 * holds are exactly the confirmed reservations: no seat leaks.
 *
 * <p>The real orchestrator runs (consumer, outbox publisher and compensation retrier all on their
 * timers) against real Postgres and Redpanda. The test plays inventory and payment, badly on
 * purpose:
 * <ul>
 *   <li>a slot with fewer seats than reservations, so some are rejected;</li>
 *   <li>30% of payments fail;</li>
 *   <li>50% of ReleaseSlot commands are dropped (release "failed"), so the orchestrator must
 *       retry, and some reservations run out of attempts and land in COMPENSATION_FAILED, which
 *       the test then replays the way an operator would;</li>
 *   <li>20% of answers are delivered twice.</li>
 * </ul>
 * Inventory's own invariant (available + holds = capacity) is checked against real inventory
 * code in inventory-service's CapacityInvariantTest; the end-to-end chaos run
 * ({@code make demo-saga-compensation}) checks both on the real stack.
 */
@SpringBootTest(properties = {
        "outbox.publisher.scheduling-enabled=true",
        "saga.compensation.scheduling-enabled=true",
        "saga.compensation.poll-interval=100ms",
        "saga.compensation.initial-backoff=200ms",
        "saga.compensation.max-attempts=4"})
@Import(ReservationTestcontainers.class)
class SagaInvariantTest {

    private static final int RESERVATIONS = 150;
    private static final int SEATS = 120;

    @Autowired
    OutboxReservationCreator creator;

    @Autowired
    SagaOrchestrator orchestrator;

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    EventEnvelopeCodec codec;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    RedpandaContainer redpanda;

    private final Set<UUID> ours = ConcurrentHashMap.newKeySet();
    /** The fake inventory: which of our reservations hold a seat right now. */
    private final Set<UUID> seatHolders = ConcurrentHashMap.newKeySet();
    private final AtomicInteger freeSeats = new AtomicInteger(SEATS);
    private final AtomicInteger droppedReleases = new AtomicInteger();
    private final AtomicBoolean running = new AtomicBoolean(true);

    @Test
    void everyReservationEndsInExactlyOneTerminalStateAndNoSeatLeaks() throws InterruptedException {
        Thread participants = Thread.ofPlatform().name("fake-inventory-and-payment").start(this::playParticipants);
        UUID slotId = UUID.randomUUID();
        for (int i = 0; i < RESERVATIONS; i++) {
            ours.add(creator.create(new NewReservation(UUID.randomUUID(), slotId, 2500, "key-" + UUID.randomUUID())).id());
        }

        int replays = 0;
        while (true) {
            await().atMost(Duration.ofSeconds(90)).pollInterval(Duration.ofMillis(250)).until(this::allTerminal);
            List<UUID> parked = withStatus(ReservationStatus.COMPENSATION_FAILED);
            if (parked.isEmpty()) {
                break;
            }
            for (UUID id : parked) { // the operator replays every parked compensation
                orchestrator.replayCompensation(id);
                replays++;
            }
        }
        running.set(false);
        participants.join();

        Map<ReservationStatus, Integer> counts = statusCounts();
        assertThat(counts.values().stream().mapToInt(Integer::intValue).sum()).isEqualTo(RESERVATIONS);
        assertThat(counts.keySet()).allMatch(ReservationStatus::isTerminal);
        assertThat(finalEventsPerReservation()).as("final events per reservation").containsOnly(1);
        int confirmed = counts.getOrDefault(ReservationStatus.CONFIRMED, 0);
        assertThat(seatHolders).as("seats still held = confirmed reservations: no leak").hasSize(confirmed);
        assertThat(freeSeats.get() + seatHolders.size()).isEqualTo(SEATS);
        // The run really went through the failure paths.
        assertThat(counts.getOrDefault(ReservationStatus.CANCELLED, 0)).as("cancelled after a failed payment").isPositive();
        assertThat(counts.getOrDefault(ReservationStatus.REJECTED_NO_SLOT, 0)).as("rejected, no seat").isPositive();
        assertThat(droppedReleases.get()).as("ReleaseSlot commands dropped (forcing retries)").isPositive();
        System.out.printf("Saga invariant run: %s, replays %d, dropped releases %d%n", counts, replays,
                droppedReleases.get());
    }

    /** Fake inventory and payment. Fixed seed: the same mix of decisions every run. */
    private void playParticipants() {
        Random random = new Random(11);
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, redpanda.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "fake-participants-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(Topics.RESERVATION_EVENTS));
            while (running.get()) {
                consumer.poll(Duration.ofMillis(100)).forEach(record -> react(codec.fromJson(record.value()), random));
            }
        }
    }

    private void react(EventEnvelope event, Random random) {
        UUID id = event.aggregateId();
        if (!ours.contains(id)) {
            return;
        }
        switch (event.type()) {
            case Events.RESERVATION_REQUESTED -> {
                boolean gotSeat = takeSeat();
                if (gotSeat) {
                    seatHolders.add(id);
                }
                answer(Topics.INVENTORY_EVENTS, gotSeat ? Events.SLOT_HELD : Events.SLOT_REJECTED, id, random);
            }
            case Events.PAYMENT_REQUESTED -> answer(Topics.PAYMENT_EVENTS,
                    random.nextDouble() < 0.3 ? Events.PAYMENT_FAILED : Events.PAYMENT_SUCCEEDED, id, random);
            case Events.RELEASE_SLOT -> {
                if (random.nextDouble() < 0.5) {
                    droppedReleases.incrementAndGet(); // the release "failed": no answer at all
                    return;
                }
                if (seatHolders.remove(id)) {
                    freeSeats.incrementAndGet();
                }
                answer(Topics.INVENTORY_EVENTS, Events.SLOT_RELEASED, id, random);
            }
            default -> {
                // ReservationConfirmed / ReservationCancelled: final facts, nothing to answer.
            }
        }
    }

    private boolean takeSeat() {
        int free;
        do {
            free = freeSeats.get();
            if (free == 0) {
                return false;
            }
        } while (!freeSeats.compareAndSet(free, free - 1));
        return true;
    }

    private void answer(String topic, String type, UUID reservationId, Random random) {
        EventEnvelope event = EventEnvelope.newEvent(type, reservationId, 1, null,
                codec.mapper().valueToTree(Map.of("reservationId", reservationId.toString())));
        String json = codec.toJson(event);
        kafka.send(topic, reservationId.toString(), json).join();
        if (random.nextDouble() < 0.2) {
            kafka.send(topic, reservationId.toString(), json).join(); // duplicate delivery
        }
    }

    private boolean allTerminal() {
        return statusCounts().entrySet().stream()
                .allMatch(e -> e.getKey().isTerminal()) && statusCounts().values().stream()
                .mapToInt(Integer::intValue).sum() == RESERVATIONS;
    }

    private Map<ReservationStatus, Integer> statusCounts() {
        Map<ReservationStatus, Integer> counts = new ConcurrentHashMap<>();
        jdbc.sql("SELECT status, count(*) AS n FROM reservation WHERE id IN (:ids) GROUP BY status")
                .param("ids", ours)
                .query((rs, rowNum) -> counts.put(ReservationStatus.valueOf(rs.getString("status")), rs.getInt("n")))
                .list();
        return counts;
    }

    private List<UUID> withStatus(ReservationStatus status) {
        return new ArrayList<>(jdbc.sql("SELECT id FROM reservation WHERE id IN (:ids) AND status = :status")
                .param("ids", ours).param("status", status.name()).query(UUID.class).list());
    }

    /** How many final facts (ReservationConfirmed or ReservationCancelled) each reservation produced. */
    private List<Integer> finalEventsPerReservation() {
        return jdbc.sql("""
                        SELECT count(o.id) FROM reservation r
                        LEFT JOIN outbox o ON o.aggregate_id = r.id
                            AND o.event_type IN ('ReservationConfirmed', 'ReservationCancelled')
                        WHERE r.id IN (:ids)
                        GROUP BY r.id
                        """)
                .param("ids", ours).query(Integer.class).list();
    }
}
