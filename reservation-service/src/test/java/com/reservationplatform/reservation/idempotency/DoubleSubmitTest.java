package com.reservationplatform.reservation.idempotency;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.IntFunction;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;

import com.reservationplatform.reservation.ReservationTestcontainers;
import com.reservationplatform.reservation.reservation.NewReservation;
import com.reservationplatform.reservation.reservation.OutboxReservationCreator;
import com.reservationplatform.reservation.reservation.ReservationRepository;
import com.reservationplatform.reservation.reservation.ReservationService;
import com.reservationplatform.reservation.reservation.ReservationView;

import tools.jackson.databind.json.JsonMapper;

/** Failure mode 2, double submit: 50 parallel requests with ONE Idempotency-Key. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(ReservationTestcontainers.class)
class DoubleSubmitTest {

    private static final int PARALLEL = 50;

    @Value("${local.server.port}")
    int port;

    @Autowired
    ReservationService service;

    @Autowired
    OutboxReservationCreator creator;

    @Autowired
    ReservationRepository reservations;

    @Autowired
    JdbcClient jdbc;

    private final HttpClient http = HttpClient.newHttpClient();
    private final JsonMapper json = JsonMapper.builder().build();

    @Test
    void fifty_parallel_posts_with_one_key_create_exactly_one_reservation() throws Exception {
        UUID userId = UUID.randomUUID();
        String key = "key-" + UUID.randomUUID();
        String body = "{\"userId\":\"" + userId + "\",\"slotId\":\"" + UUID.randomUUID() + "\",\"amountCents\":2500}";

        List<HttpResponse<String>> responses = parallel(PARALLEL, i -> () -> http.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/reservations"))
                        .header("Content-Type", "application/json")
                        .header("Idempotency-Key", key)
                        .POST(HttpRequest.BodyPublishers.ofString(body))
                        .build(),
                HttpResponse.BodyHandlers.ofString()));

        assertThat(responses).extracting(HttpResponse::statusCode).containsOnly(202);
        String firstId = idOf(responses.getFirst());
        assertThat(responses).extracting(this::idOf)
                .as("all 50 responses are the SAME reservation").containsOnly(firstId);
        assertThat(reservationsOf(userId)).isEqualTo(1);
        assertThat(outboxEventsOf(userId)).as("and exactly one ReservationRequested").isEqualTo(1);
    }

    @Test
    void naive_creates_one_reservation_per_request() throws Exception {
        NewReservation request = new NewReservation(UUID.randomUUID(), UUID.randomUUID(), 2500, "key-" + UUID.randomUUID());

        parallel(PARALLEL, i -> () -> service.createWithoutIdempotencyCheck(request));

        assertThat(reservationsOf(request.userId())).isEqualTo(PARALLEL);
    }

    @Test
    void with_redis_down_the_postgres_unique_constraint_still_allows_only_one() throws Exception {
        IdempotencyGuard guardWithoutRedis = new IdempotencyGuard(unreachableRedis(), reservations,
                JsonMapper.builder().build(), Duration.ofSeconds(30), Duration.ofHours(24), Duration.ofSeconds(5));
        NewReservation request = new NewReservation(UUID.randomUUID(), UUID.randomUUID(), 2500, "key-" + UUID.randomUUID());

        List<ReservationView> results = parallel(PARALLEL,
                i -> () -> guardWithoutRedis.execute(request.idempotencyKey(), () -> creator.create(request)));

        assertThat(results).extracting(ReservationView::id).containsOnly(results.getFirst().id());
        assertThat(reservationsOf(request.userId())).isEqualTo(1);
    }

    @Test
    void a_later_retry_gets_the_original_response() {
        NewReservation request = new NewReservation(UUID.randomUUID(), UUID.randomUUID(), 2500, "key-" + UUID.randomUUID());

        ReservationView first = service.createIdempotently(request.idempotencyKey(), request);
        ReservationView retry = service.createIdempotently(request.idempotencyKey(), request);

        assertThat(retry).isEqualTo(first);
        assertThat(reservationsOf(request.userId())).isEqualTo(1);
    }

    private String idOf(HttpResponse<String> response) {
        return json.readTree(response.body()).get("id").asString();
    }

    private int reservationsOf(UUID userId) {
        return jdbc.sql("SELECT count(*) FROM reservation WHERE user_id = :u").param("u", userId)
                .query(Integer.class).single();
    }

    private int outboxEventsOf(UUID userId) {
        return jdbc.sql("SELECT count(*) FROM outbox o JOIN reservation r ON r.id = o.aggregate_id WHERE r.user_id = :u")
                .param("u", userId).query(Integer.class).single();
    }

    /** A Redis client pointed at a port where nothing listens, with short timeouts. */
    static StringRedisTemplate unreachableRedis() {
        LettuceConnectionFactory factory = new LettuceConnectionFactory(
                new RedisStandaloneConfiguration("localhost", 1),
                LettuceClientConfiguration.builder().commandTimeout(Duration.ofMillis(200)).build());
        factory.afterPropertiesSet();
        return new StringRedisTemplate(factory);
    }

    /** Runs N tasks released at the same instant; returns their results in order. */
    static <T> List<T> parallel(int n, IntFunction<Callable<T>> task) throws Exception {
        CountDownLatch ready = new CountDownLatch(n);
        CountDownLatch go = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newFixedThreadPool(n)) {
            List<Future<T>> futures = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                Callable<T> callable = task.apply(i);
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    go.await();
                    return callable.call();
                }));
            }
            ready.await();
            go.countDown();
            List<T> results = new ArrayList<>();
            for (Future<T> f : futures) {
                results.add(f.get());
            }
            return results;
        }
    }
}
