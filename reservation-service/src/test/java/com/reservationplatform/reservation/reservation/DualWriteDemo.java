package com.reservationplatform.reservation.reservation;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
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
import com.reservationplatform.reservation.messaging.Topics;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/**
 * {@code make demo-dual-write}: 100 reservations, with simulated crashes, naive vs outbox.
 * Not named *Test, so {@code make test} skips it. Fails if the outbox version loses anything.
 */
@SpringBootTest(properties = {"logging.level.root=WARN", "spring.main.banner-mode=off"})
@Import(ReservationTestcontainers.class)
class DualWriteDemo {

    private static final int RESERVATIONS = 100;
    /** Fraction of naive requests that "crash" between commit and send. */
    private static final double REQUEST_CRASH_RATE = 0.30;
    /** Chance the publisher "crashes" after each broker ack, before marking the row sent. */
    private static final double PUBLISHER_CRASH_RATE = 0.03;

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
    RedpandaContainer redpanda;

    @Autowired
    JdbcClient jdbc;

    @Test
    void printBeforeAndAfter() {
        Random random = new Random(42); // fixed seed: the same crashes on every run

        // ---- BEFORE: save, then send ----
        int[] naiveCrashes = {0};
        NaiveDualWriteReservationCreator naive = new NaiveDualWriteReservationCreator(reservations, tx, kafka, codec,
                () -> {
                    if (random.nextDouble() < REQUEST_CRASH_RATE) {
                        naiveCrashes[0]++;
                        throw new SimulatedCrashException("after commit, before Kafka send");
                    }
                });
        UUID naiveUser = UUID.randomUUID();
        for (int i = 0; i < RESERVATIONS; i++) {
            try {
                naive.create(new NewReservation(naiveUser, UUID.randomUUID(), 2500, null));
            } catch (SimulatedCrashException expected) {
                // the "process" died; the row is already committed
            }
        }
        Set<UUID> naiveIds = idsOf(naiveUser);
        List<EventEnvelope> naiveEvents = eventsFor(naiveIds, naiveIds.size());
        int naiveLost = naiveIds.size() - uniqueIds(naiveEvents).size();

        // ---- AFTER: outbox. Every request commits reservation + event, then the "service dies"
        // before publishing. On "restart" the publisher runs and itself crashes now and then. ----
        UUID outboxUser = UUID.randomUUID();
        for (int i = 0; i < RESERVATIONS; i++) {
            outboxCreator.create(new NewReservation(outboxUser, UUID.randomUUID(), 2500, "demo-" + UUID.randomUUID()));
        }
        Set<UUID> outboxIds = idsOf(outboxUser);
        int[] publisherCrashes = {0};
        OutboxPublisher crashingPublisher = new OutboxPublisher(jdbc, tx, kafka, new SimpleMeterRegistry(), 10,
                Duration.ofSeconds(10), () -> {
                    if (random.nextDouble() < PUBLISHER_CRASH_RATE) {
                        publisherCrashes[0]++;
                        throw new SimulatedCrashException("after broker ack, before marking published");
                    }
                });
        for (int run = 0; run < 1_000 && pending() > 0; run++) {
            try {
                crashingPublisher.publishPendingBatch();
            } catch (SimulatedCrashException expected) {
                // the publisher "died"; its batch rolled back and will be resent by the next run
            }
        }
        List<EventEnvelope> outboxEvents = eventsFor(outboxIds, Integer.MAX_VALUE);
        Set<UUID> delivered = uniqueIds(outboxEvents);
        int outboxLost = outboxIds.size() - delivered.size();
        int duplicateCopies = outboxEvents.size() - delivered.size();

        System.out.printf("%n=== DUAL WRITE (failure mode 1): %d reservations, the process 'dies' between DB commit and Kafka send ===%n%n",
                RESERVATIONS);
        System.out.printf("%-40s %13s %8s %18s %6s%n", "strategy", "reservations", "crashes", "events delivered", "LOST");
        System.out.printf("%-40s %13d %8d %18d %6d%n", "BEFORE  save() then kafka.send()",
                naiveIds.size(), naiveCrashes[0], uniqueIds(naiveEvents).size(), naiveLost);
        System.out.printf("%-40s %13d %8d %18d %6d%n", "AFTER   transactional outbox + publisher",
                outboxIds.size(), publisherCrashes[0], delivered.size(), outboxLost);
        System.out.printf("%nOutbox duplicate copies on the topic: %d (same eventId as the original; the consumer's%n",
                duplicateCopies);
        System.out.println("inbox skips them). The outbox trades 'maybe lost' for 'maybe twice', and 'twice' is fixable.");
        System.out.println("Naive crashes leave a reservation PENDING forever: inventory was never told.\n");

        assertThat(outboxLost).as("the outbox must never lose an event").isZero();
    }

    private Set<UUID> idsOf(UUID userId) {
        return new HashSet<>(jdbc.sql("SELECT id FROM reservation WHERE user_id = :u").param("u", userId)
                .query(UUID.class).list());
    }

    private int pending() {
        return jdbc.sql("SELECT count(*) FROM outbox WHERE published_at IS NULL").query(Integer.class).single();
    }

    private List<EventEnvelope> eventsFor(Set<UUID> ids, int expected) {
        return TopicReader.read(redpanda.getBootstrapServers(), Topics.RESERVATION_EVENTS,
                e -> ids.contains(e.aggregateId()), expected, Duration.ofSeconds(10));
    }

    private static Set<UUID> uniqueIds(List<EventEnvelope> events) {
        Set<UUID> ids = new HashSet<>();
        for (EventEnvelope e : new ArrayList<>(events)) {
            ids.add(e.aggregateId());
        }
        return ids;
    }
}
