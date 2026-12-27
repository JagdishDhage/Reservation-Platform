package com.reservationplatform.inventory.messaging;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.redpanda.RedpandaContainer;

import com.reservationplatform.common.deadletter.DeadLetterHeaders;
import com.reservationplatform.common.deadletter.DlqReplayer;
import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.inventory.InventoryTestcontainers;
import com.reservationplatform.inventory.slot.SlotService;

/**
 * {@code make demo-poison-message}: 100 good ReservationRequested events with one poison message
 * in the middle, all on ONE partition, through the real inventory consumer (real Redpanda and
 * Postgres). The make target runs it twice: {@code -Dpoison.demo.mode=naive}, then {@code fixed}.
 * Production retry settings: 4 tries, backoff 1 s, 2 s, 4 s.
 *
 * <p>Not named *Test, so {@code make test} skips it.
 */
@SpringBootTest(properties = {"logging.level.root=WARN", "spring.main.banner-mode=off",
        "messaging.retry.initial-backoff=1s"})
@Import(InventoryTestcontainers.class)
class PoisonMessageDemo {

    private static final String MODE = System.getProperty("poison.demo.mode", "fixed");
    private static final int GOOD = 100;
    private static final Duration NAIVE_WATCH = Duration.ofSeconds(20);
    private static final String DLQ = "reservation.events.dlq";

    @DynamicPropertySource
    static void mode(DynamicPropertyRegistry registry) {
        registry.add("demo.naive.poison-message", () -> String.valueOf(MODE.equals("naive")));
    }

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

    @Test
    void run() throws Exception {
        UUID slotId = slots.create(500).id();
        List<EventEnvelope> events = new ArrayList<>();
        for (int i = 0; i <= GOOD; i++) {
            events.add(requested(UUID.randomUUID(), slotId));
        }
        EventEnvelope poison = events.get(GOOD / 2);
        poisonPill.poison(poison.eventId());

        System.out.printf("%n=== POISON MESSAGE (failure mode 7), %s: %d good events + 1 poison at position %d, one partition ===%n",
                MODE.toUpperCase(), GOOD, GOOD / 2 + 1);
        long start = System.nanoTime();
        events.forEach(e -> kafka.send(Topics.RESERVATION_EVENTS, 0, e.aggregateId().toString(), codec.toJson(e)).join());

        if (MODE.equals("naive")) {
            runNaive(slotId, start);
        } else {
            runFixed(slotId, poison, start);
        }
    }

    private void runNaive(UUID slotId, long start) throws InterruptedException {
        waitUntil(() -> holds(slotId) >= GOOD / 2, Duration.ofSeconds(20));
        System.out.printf("  %5.1f s  %d events before the poison handled%n", seconds(start), holds(slotId));
        Thread.sleep(NAIVE_WATCH.toMillis());
        int handled = holds(slotId);
        System.out.printf("  %5.1f s  still %d handled: the consumer has retried the poison every second for %d s,%n",
                seconds(start), handled, NAIVE_WATCH.toSeconds());
        System.out.printf("           and the %d good events behind it have not moved (handled behind the poison: %d of %d)%n",
                GOOD / 2, handled - GOOD / 2, GOOD / 2);

        poisonPill.cure();
        long cured = System.nanoTime();
        waitUntil(() -> holds(slotId) == GOOD + 1, Duration.ofSeconds(30));
        System.out.printf("  %5.1f s  fix deployed (poison cured): all %d handled %.1f s later. Blocked, not lost.%n",
                seconds(start), holds(slotId), seconds(cured));
        System.out.println();
        System.out.println("Read it: in-place retry forever keeps the partition's position on the bad record. Kafka");
        System.out.println("delivers a partition in order, so every event behind it waits until a human fixes the bug.");
        System.out.println("Here that is 50 reservations stuck PENDING for as long as the fix takes.\n");
        assertThat(handled).as("nothing behind the poison was handled").isEqualTo(GOOD / 2);
    }

    private void runFixed(UUID slotId, EventEnvelope poison, long start) {
        waitUntil(() -> holds(slotId) == GOOD, Duration.ofSeconds(30));
        double allGood = seconds(start);
        System.out.printf("  %5.1f s  all %d good events handled (the poison went to reservation.events.retry)%n",
                allGood, GOOD);

        var parked = RawTopicReader.read(redpanda.getBootstrapServers(), DLQ,
                r -> r.value() != null && r.value().contains(poison.eventId().toString()), 1, Duration.ofSeconds(30));
        assertThat(parked).hasSize(1);
        double parkedAt = seconds(start);
        System.out.printf("  %5.1f s  poison parked on %s after %s attempts, error %s%n", parkedAt, DLQ,
                DeadLetterHeaders.text(parked.getFirst().headers(), DeadLetterHeaders.ATTEMPTS),
                simpleName(DeadLetterHeaders.text(parked.getFirst().headers(), DeadLetterHeaders.ERROR_CLASS)));
        System.out.printf("           handled: %d of %d good, parked: 1%n", holds(slotId), GOOD);

        poisonPill.cure();
        long replayStart = System.nanoTime();
        List<DlqReplayer.Line> lines = new DlqReplayer(redpanda.getBootstrapServers()).replay(DLQ,
                new DlqReplayer.Selection(Set.of(poison.eventId().toString()), null, false), false, line -> { });
        waitUntil(() -> holds(slotId) == GOOD + 1, Duration.ofSeconds(30));
        System.out.printf("  %5.1f s  fix deployed, replay tool republished %d record(s): handled %d of %d, %.1f s after replay%n",
                seconds(start), lines.stream().filter(l -> l.action().startsWith("replayed")).count(), holds(slotId),
                GOOD + 1, seconds(replayStart));
        System.out.println();
        System.out.println("Read it: the poison left the partition at once (to the retry topic), so the 100 good events");
        System.out.println("did not wait for it. It was tried 4 times (1 s, 2 s, 4 s apart), then parked with its error");
        System.out.println("and attempt count. After the fix, the replay tool sent it back and it was handled.\n");
        assertThat(holds(slotId)).isEqualTo(GOOD + 1);
    }

    private int holds(UUID slotId) {
        return jdbc.sql("SELECT count(*) FROM slot_hold WHERE slot_id = ?").param(slotId).query(Integer.class).single();
    }

    private static void waitUntil(BooleanSupplier condition, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("timed out after " + timeout);
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
    }

    private static double seconds(long since) {
        return (System.nanoTime() - since) / 1e9;
    }

    private static String simpleName(String className) {
        return className == null ? "-" : className.substring(className.lastIndexOf('$') + 1);
    }

    private EventEnvelope requested(UUID reservationId, UUID slotId) {
        return EventEnvelope.newEvent(Events.RESERVATION_REQUESTED, reservationId, 1, null,
                codec.mapper().valueToTree(Map.of(
                        "reservationId", reservationId.toString(), "slotId", slotId.toString(),
                        "userId", UUID.randomUUID().toString(), "amountCents", 2500)));
    }
}
