package com.reservationplatform.reservation.saga;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import com.reservationplatform.reservation.reservation.ReservationStatus;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * {@code make demo-saga-compensation}: the chaos run against the REAL stack (docker compose):
 * inventory, reservation and payment, with the fake provider failing 30% of charges.
 *
 * <p>1000 reservations on one slot with 1000 seats. While the sagas run, a sampler checks the
 * capacity invariant ({@code available + activeHolds == capacity}) over and over through
 * {@code GET /slots/{id}}. When everything has settled it prints the terminal-state counts and
 * the leaked seats: seats still held that no confirmed reservation owns.
 *
 * <p>Not a {@code *Test}, so {@code make test} skips it; it needs the stack running. The make
 * target starts the stack in the right mode and passes {@code -Dsaga.demo.mode=naive|fixed}.
 */
class SagaCompensationDemo {

    private static final String INVENTORY = "http://localhost:8081";
    private static final String RESERVATION = "http://localhost:8082";
    private static final int RESERVATIONS = 1000;
    private static final int CAPACITY = 1000;
    private static final int CLIENT_THREADS = 32;
    private static final Duration SETTLE_TIMEOUT = Duration.ofMinutes(3);

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final JsonMapper json = JsonMapper.builder().build();

    @Test
    void chaosRun() throws Exception {
        String mode = System.getProperty("saga.demo.mode", "fixed");
        boolean naive = mode.equals("naive");
        UUID slotId = UUID.fromString(post(INVENTORY + "/slots", "{\"capacity\":" + CAPACITY + "}").get("id").asString());

        Sampler sampler = new Sampler(slotId);
        Thread samplerThread = Thread.ofPlatform().name("invariant-sampler").start(sampler);
        long start = System.nanoTime();
        List<UUID> ids = createReservations(slotId);
        Map<UUID, ReservationStatus> finalStatus = awaitSettled(ids, naive);
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;
        sampler.stop.set(true);
        samplerThread.join();

        JsonNode slot = get(INVENTORY + "/slots/" + slotId);
        int available = slot.get("available").asInt();
        int activeHolds = slot.get("activeHolds").asInt();
        Map<ReservationStatus, Integer> counts = new EnumMap<>(ReservationStatus.class);
        finalStatus.values().forEach(s -> counts.merge(s, 1, Integer::sum));
        int confirmed = counts.getOrDefault(ReservationStatus.CONFIRMED, 0);
        int leaked = activeHolds - confirmed;

        print(mode, counts, sampler, available, activeHolds, leaked, elapsedMs);
        if (!naive) {
            assertThat(sampler.violations.get()).as("invariant violations").isZero();
            assertThat(leaked).as("leaked seats").isZero();
            assertThat(finalStatus.values()).allMatch(ReservationStatus::isTerminal);
        }
    }

    private List<UUID> createReservations(UUID slotId) throws Exception {
        try (ExecutorService pool = Executors.newFixedThreadPool(CLIENT_THREADS)) {
            List<Future<UUID>> futures = new ArrayList<>();
            for (int i = 0; i < RESERVATIONS; i++) {
                futures.add(pool.submit(() -> {
                    String body = "{\"userId\":\"" + UUID.randomUUID() + "\",\"slotId\":\"" + slotId
                            + "\",\"amountCents\":2500}";
                    HttpRequest request = HttpRequest.newBuilder(URI.create(RESERVATION + "/reservations"))
                            .header("Content-Type", "application/json")
                            .header("Idempotency-Key", "chaos-" + UUID.randomUUID())
                            .POST(HttpRequest.BodyPublishers.ofString(body)).build();
                    HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
                    if (response.statusCode() != 202) {
                        throw new IllegalStateException("POST /reservations -> " + response.statusCode() + " " + response.body());
                    }
                    return UUID.fromString(json.readTree(response.body()).get("id").asString());
                }));
            }
            List<UUID> ids = new ArrayList<>();
            for (Future<UUID> future : futures) {
                ids.add(future.get());
            }
            return ids;
        }
    }

    /**
     * Polls until no reservation is still moving. Fixed mode: every one terminal. Naive mode:
     * PAYMENT_FAILED never moves on (nobody releases the seat), so it counts as settled there.
     */
    private Map<UUID, ReservationStatus> awaitSettled(List<UUID> ids, boolean naive) throws Exception {
        Map<UUID, ReservationStatus> status = new ConcurrentHashMap<>();
        List<UUID> moving = new ArrayList<>(ids);
        long deadline = System.nanoTime() + SETTLE_TIMEOUT.toNanos();
        try (ExecutorService pool = Executors.newFixedThreadPool(CLIENT_THREADS)) {
            while (!moving.isEmpty() && System.nanoTime() < deadline) {
                List<Future<?>> polls = new ArrayList<>();
                for (UUID id : moving) {
                    polls.add(pool.submit(() -> {
                        status.put(id, ReservationStatus.valueOf(get(RESERVATION + "/reservations/" + id).get("status").asString()));
                        return null;
                    }));
                }
                for (Future<?> poll : polls) {
                    poll.get();
                }
                moving.removeIf(id -> settled(status.get(id), naive));
                if (!moving.isEmpty()) {
                    Thread.sleep(500);
                }
            }
        }
        return status;
    }

    private static boolean settled(ReservationStatus status, boolean naive) {
        return status.isTerminal() || (naive && status == ReservationStatus.PAYMENT_FAILED);
    }

    private void print(String mode, Map<ReservationStatus, Integer> counts, Sampler sampler, int available,
                       int activeHolds, int leaked, long elapsedMs) {
        System.out.println();
        System.out.printf("=== SAGA COMPENSATION (failure mode 5), %s: %d reservations, capacity %d, FAIL_RATE=0.3 ===%n",
                mode.toUpperCase(), RESERVATIONS, CAPACITY);
        System.out.println("Final status counts:");
        for (ReservationStatus s : ReservationStatus.values()) {
            System.out.printf("  %-20s %5d%s%n", s, counts.getOrDefault(s, 0), s.isTerminal() ? "" : "   (not terminal)");
        }
        System.out.printf("Capacity invariant (available + activeHolds == capacity): %d samples, %d violations%n",
                sampler.samples.get(), sampler.violations.get());
        System.out.printf("Slot at the end: available %d, activeHolds %d, confirmed %d%n",
                available, activeHolds, counts.getOrDefault(ReservationStatus.CONFIRMED, 0));
        System.out.printf("LEAKED SEATS (held, but no confirmed reservation owns them): %d%n", leaked);
        System.out.printf("Settled in %.1f s%n", elapsedMs / 1000.0);
        if (mode.equals("naive")) {
            System.out.println("Read it: the invariant still holds (every seat is either free or held), but the held");
            System.out.println("seats of failed payments belong to nobody. The slot looks sold out while those seats");
            System.out.println("are empty. Only the hold-expiry job (TTL 10 min) would ever give them back.");
        } else {
            System.out.println("Read it: every failed payment sent ReleaseSlot, inventory gave the seat back, and the");
            System.out.println("reservation ended CANCELLED. Held seats == confirmed reservations: nothing leaked.");
        }
        System.out.println();
    }

    private JsonNode get(String url) throws Exception {
        HttpResponse<String> response = http.send(HttpRequest.newBuilder(URI.create(url)).build(),
                HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new IllegalStateException("GET " + url + " -> " + response.statusCode());
        }
        return json.readTree(response.body());
    }

    private JsonNode post(String url, String body) throws Exception {
        HttpResponse<String> response = http.send(HttpRequest.newBuilder(URI.create(url))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
        return json.readTree(response.body());
    }

    /** Reads the slot over and over; each read is one SQL statement, so one consistent snapshot. */
    private final class Sampler implements Runnable {

        final AtomicBoolean stop = new AtomicBoolean();
        final AtomicInteger samples = new AtomicInteger();
        final AtomicInteger violations = new AtomicInteger();
        private final UUID slotId;

        Sampler(UUID slotId) {
            this.slotId = slotId;
        }

        @Override
        public void run() {
            while (!stop.get()) {
                try {
                    JsonNode slot = get(INVENTORY + "/slots/" + slotId);
                    if (slot.get("available").asInt() + slot.get("activeHolds").asInt() != slot.get("capacity").asInt()) {
                        violations.incrementAndGet();
                    }
                    samples.incrementAndGet();
                    Thread.sleep(20);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }
        }
    }
}
