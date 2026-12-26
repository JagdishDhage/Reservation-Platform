package com.reservationplatform.gateway;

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
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * {@code make demo-redis-down}: traffic through the gateway of the REAL stack (docker compose),
 * while Redis is stopped and started again.
 *
 * <p>Three demo users, two client threads each. Every loop: create a reservation, send the SAME
 * request again with the same Idempotency-Key (a client retry), and read the slot. Requests go
 * faster than the per-user limit on purpose, so 429s show that rate limiting works.
 *
 * <p>Phases: BEFORE (Redis up), DURING ({@code docker compose stop redis}), AFTER
 * ({@code docker compose start redis}). Per phase it prints the status codes, latency and the
 * result of one token refresh. At the end it checks correctness straight from the services:
 * one reservation per key, every saga finished, the capacity invariant, and no leaked seats.
 *
 * <p>Not a {@code *Test}, so {@code make test} skips it; it needs the stack running (the make
 * target starts it with the demo's rate limits).
 */
class RedisDownDemo {

    private static final String GATEWAY = "http://localhost:8080";
    private static final String INVENTORY = "http://localhost:8081";
    private static final String RESERVATION = "http://localhost:8082";
    private static final String COMPOSE_FILE = "../infra/docker-compose.yml";
    private static final Duration PHASE = Duration.ofSeconds(15);
    private static final int CAPACITY = 10_000;
    private static final int THREADS_PER_USER = 2;
    private static final Map<String, String> USERS = Map.of(
            "alice", "alice-demo-password", "bob", "bob-demo-password", "carol", "carol-demo-password");

    enum Phase { BEFORE, DURING, AFTER }

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final JsonMapper json = JsonMapper.builder().build();

    private volatile Phase phase = Phase.BEFORE;
    private final Map<Phase, Stats> stats = new EnumMap<>(Map.of(
            Phase.BEFORE, new Stats(), Phase.DURING, new Stats(), Phase.AFTER, new Stats()));
    private final Map<String, Set<String>> idsPerKey = new ConcurrentHashMap<>();
    private final AtomicLong first429AfterRestartNanos = new AtomicLong();
    private volatile long redisStartedNanos;

    @Test
    void redisGoesDownAndComesBack() throws Exception {
        Map<String, String> access = new ConcurrentHashMap<>();
        Map<String, String> refresh = new ConcurrentHashMap<>();
        for (Map.Entry<String, String> user : USERS.entrySet()) {
            JsonNode tokens = post(GATEWAY + "/auth/login", "{\"username\":\"" + user.getKey() + "\",\"password\":\""
                    + user.getValue() + "\"}", Map.of()).json();
            access.put(user.getKey(), tokens.get("accessToken").asString());
            refresh.put(user.getKey(), tokens.get("refreshToken").asString());
        }
        String slotId = post(GATEWAY + "/slots", "{\"capacity\":" + CAPACITY + "}",
                Map.of("Authorization", "Bearer " + access.get("alice"))).json().get("id").asString();

        AtomicBoolean stop = new AtomicBoolean();
        Map<Phase, Integer> refreshStatus = new EnumMap<>(Phase.class);
        try (ExecutorService pool = Executors.newFixedThreadPool(USERS.size() * THREADS_PER_USER)) {
            for (String user : USERS.keySet()) {
                for (int t = 0; t < THREADS_PER_USER; t++) {
                    pool.submit(() -> traffic(access.get(user), slotId, stop));
                }
            }
            try {
                Thread.sleep(PHASE.toMillis() / 2);
                refreshStatus.put(Phase.BEFORE, refresh("alice", refresh));
                Thread.sleep(PHASE.toMillis() / 2);

                compose("stop", "redis");
                phase = Phase.DURING;
                Thread.sleep(PHASE.toMillis() / 2);
                refreshStatus.put(Phase.DURING, refresh("alice", refresh));
                Thread.sleep(PHASE.toMillis() / 2);
            } finally {
                compose("start", "redis"); // always, even if something above failed
                redisStartedNanos = System.nanoTime();
                phase = Phase.AFTER;
            }
            Thread.sleep(PHASE.toMillis() / 2);
            refreshStatus.put(Phase.AFTER, refresh("alice", refresh));
            Thread.sleep(PHASE.toMillis() / 2);
            stop.set(true);
        }

        Correctness result = checkCorrectness(slotId);
        print(refreshStatus, result);

        assertThat(stats.values().stream().mapToLong(s -> s.count("5xx") + s.count("error")).sum())
                .as("no 5xx and no failed connections in any phase").isZero();
        assertThat(stats.get(Phase.DURING).count("429")).as("rate limiting fails open while Redis is down").isZero();
        assertThat(refreshStatus.get(Phase.DURING)).as("refresh fails closed while Redis is down").isEqualTo(503);
        assertThat(result.keysWithMoreThanOneReservation).as("one reservation per Idempotency-Key").isZero();
        assertThat(result.notTerminal).as("every saga finished").isZero();
        assertThat(result.invariantHolds).as("available + activeHolds == capacity").isTrue();
        assertThat(result.leaked).as("leaked seats").isZero();
    }

    /** One user's client loop: create, retry the same create, read the slot. */
    private void traffic(String token, String slotId, AtomicBoolean stop) {
        String userId = userId(token);
        Map<String, String> auth = Map.of("Authorization", "Bearer " + token);
        while (!stop.get()) {
            String key = "redis-down-" + UUID.randomUUID();
            String body = "{\"userId\":\"" + userId + "\",\"slotId\":\"" + slotId + "\",\"amountCents\":2500}";
            Map<String, String> headers = Map.of("Authorization", "Bearer " + token, "Idempotency-Key", key);
            for (int attempt = 0; attempt < 2; attempt++) {
                Response created = record(() -> post(GATEWAY + "/reservations", body, headers));
                if (created != null && created.status() == 202) {
                    idsPerKey.computeIfAbsent(key, k -> ConcurrentHashMap.newKeySet()).add(created.json().get("id").asString());
                }
            }
            record(() -> get(GATEWAY + "/slots/" + slotId, auth));
            sleep(Duration.ofMillis(100));
        }
    }

    private Response record(Call call) {
        Phase current = phase;
        long start = System.nanoTime();
        try {
            Response response = call.run();
            stats.get(current).add(category(response.status()), System.nanoTime() - start);
            if (response.status() == 429 && current == Phase.AFTER) {
                first429AfterRestartNanos.compareAndSet(0, System.nanoTime());
            }
            return response;
        } catch (Exception e) {
            stats.get(current).add("error", System.nanoTime() - start);
            return null;
        }
    }

    private static String category(int status) {
        if (status == 429) {
            return "429";
        }
        if (status >= 500) {
            return "5xx";
        }
        return status >= 200 && status < 300 ? "2xx" : "4xx";
    }

    private int refresh(String user, Map<String, String> refresh) throws Exception {
        Response response = post(GATEWAY + "/auth/refresh", "{\"refreshToken\":\"" + refresh.get(user) + "\"}", Map.of());
        if (response.status() == 200) {
            refresh.put(user, response.json().get("refreshToken").asString());
        }
        return response.status();
    }

    /** Waits for every saga to finish, then reads the truth from the services (not through the gateway). */
    private Correctness checkCorrectness(String slotId) throws Exception {
        Correctness result = new Correctness();
        result.keys = idsPerKey.size();
        result.keysWithMoreThanOneReservation = idsPerKey.values().stream().filter(ids -> ids.size() > 1).count();
        List<String> ids = idsPerKey.values().stream().flatMap(Set::stream).distinct().toList();
        result.reservations = ids.size();

        long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(2);
        List<String> moving = new ArrayList<>(ids);
        while (!moving.isEmpty() && System.nanoTime() < deadline) {
            moving.removeIf(id -> {
                String status = getOrThrow(RESERVATION + "/reservations/" + id).get("status").asString();
                if (status.equals("CONFIRMED")) {
                    result.confirmed++;
                }
                return Set.of("CONFIRMED", "CANCELLED", "REJECTED_NO_SLOT", "EXPIRED", "COMPENSATION_FAILED").contains(status);
            });
            if (!moving.isEmpty()) {
                Thread.sleep(500);
            }
        }
        result.notTerminal = moving.size();

        JsonNode slot = getOrThrow(INVENTORY + "/slots/" + slotId);
        result.available = slot.get("available").asInt();
        result.activeHolds = slot.get("activeHolds").asInt();
        result.invariantHolds = result.available + result.activeHolds == slot.get("capacity").asInt();
        result.leaked = result.activeHolds - result.confirmed;
        return result;
    }

    private void print(Map<Phase, Integer> refreshStatus, Correctness result) {
        System.out.printf("%n=== REDIS DOWN (Phase 4): %d users x %d threads through the gateway, %d s per phase ===%n%n",
                USERS.size(), THREADS_PER_USER, PHASE.toSeconds());
        System.out.printf("%-8s %7s %7s %7s %7s %7s %7s %8s %8s  %s%n", "phase", "total", "2xx", "429", "4xx", "5xx",
                "error", "p50 ms", "p99 ms", "token refresh");
        for (Phase p : Phase.values()) {
            Stats s = stats.get(p);
            System.out.printf("%-8s %7d %7d %7d %7d %7d %7d %8d %8d  %s%n", p, s.total(), s.count("2xx"), s.count("429"),
                    s.count("4xx"), s.count("5xx"), s.count("error"), s.percentileMillis(50), s.percentileMillis(99),
                    refreshStatus.get(p));
        }
        long first429 = first429AfterRestartNanos.get();
        System.out.printf("%nRate limiting back after Redis restart: %s%n", first429 == 0 ? "no 429 seen in AFTER"
                : String.format("first 429 %.1f s after `docker compose start redis` returned",
                (first429 - redisStartedNanos) / 1e9));
        System.out.println();
        System.out.println("Correctness (read from inventory and reservation directly):");
        System.out.printf("  idempotency keys answered 202: %d, reservations: %d, keys with >1 reservation: %d%n",
                result.keys, result.reservations, result.keysWithMoreThanOneReservation);
        System.out.printf("  sagas not finished after 2 min: %d, confirmed: %d%n", result.notTerminal, result.confirmed);
        System.out.printf("  slot: available %d + activeHolds %d == capacity %d: %s, leaked seats: %d%n",
                result.available, result.activeHolds, CAPACITY, result.invariantHolds, result.leaked);
        System.out.println();
        System.out.println("Read it: BEFORE, many 429s (the per-user limit works). DURING, zero 429s: Redis is gone,");
        System.out.println("rate limiting fails open, and everything else still answers 2xx from Postgres; only the");
        System.out.println("token refresh is refused (503, fail closed). AFTER, 429s come back once Lettuce reconnects.");
        System.out.println("Correctness never depended on Redis: one reservation per key, no leaked seats.\n");
    }

    private void compose(String... args) throws Exception {
        List<String> command = new ArrayList<>(List.of("docker", "compose", "-f", COMPOSE_FILE));
        command.addAll(List.of(args));
        Process process = new ProcessBuilder(command).inheritIO().start();
        if (process.waitFor() != 0) {
            throw new IllegalStateException(String.join(" ", command) + " failed");
        }
    }

    private Response post(String url, String body, Map<String, String> headers) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body));
        headers.forEach(request::header);
        return send(request.build());
    }

    private Response get(String url, Map<String, String> headers) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(10));
        headers.forEach(request::header);
        return send(request.build());
    }

    private JsonNode getOrThrow(String url) {
        try {
            Response response = get(url, Map.of());
            if (response.status() != 200) {
                throw new IllegalStateException("GET " + url + " -> " + response.status());
            }
            return response.json();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private Response send(HttpRequest request) throws Exception {
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        return new Response(response.statusCode(), response.body());
    }

    /** The JWT's subject, read from its payload (the gateway has already verified the signature). */
    private String userId(String jwt) {
        String payload = new String(java.util.Base64.getUrlDecoder().decode(jwt.split("\\.")[1]));
        return json.readTree(payload).get("sub").asString();
    }

    private static void sleep(Duration duration) {
        try {
            Thread.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @FunctionalInterface
    private interface Call {
        Response run() throws Exception;
    }

    private final class Response {
        private final int status;
        private final String body;

        Response(int status, String body) {
            this.status = status;
            this.body = body;
        }

        int status() {
            return status;
        }

        JsonNode json() {
            return RedisDownDemo.this.json.readTree(body);
        }
    }

    private static final class Stats {
        private final Map<String, AtomicLong> counts = new ConcurrentHashMap<>();
        private final ConcurrentLinkedQueue<Long> nanos = new ConcurrentLinkedQueue<>();

        void add(String category, long tookNanos) {
            counts.computeIfAbsent(category, c -> new AtomicLong()).incrementAndGet();
            nanos.add(tookNanos);
        }

        long count(String category) {
            AtomicLong count = counts.get(category);
            return count == null ? 0 : count.get();
        }

        long total() {
            return nanos.size();
        }

        long percentileMillis(int p) {
            long[] sorted = nanos.stream().mapToLong(Long::longValue).sorted().toArray();
            if (sorted.length == 0) {
                return 0;
            }
            int index = Math.max(0, (int) Math.ceil(p / 100.0 * sorted.length) - 1);
            return TimeUnit.NANOSECONDS.toMillis(sorted[index]);
        }
    }

    private static final class Correctness {
        long keys;
        long reservations;
        long keysWithMoreThanOneReservation;
        int notTerminal;
        int confirmed;
        int available;
        int activeHolds;
        boolean invariantHolds;
        int leaked;
    }
}
