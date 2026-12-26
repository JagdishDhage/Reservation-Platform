package com.reservationplatform.reservation.idempotency;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

import com.reservationplatform.reservation.ReservationTestcontainers;
import com.reservationplatform.reservation.reservation.NewReservation;
import com.reservationplatform.reservation.reservation.OutboxReservationCreator;
import com.reservationplatform.reservation.reservation.ReservationRepository;
import com.reservationplatform.reservation.reservation.ReservationService;
import com.reservationplatform.reservation.reservation.ReservationView;

import tools.jackson.databind.json.JsonMapper;

/**
 * {@code make demo-double-submit}: 50 parallel requests with one Idempotency-Key.
 * Not named *Test, so {@code make test} skips it. Fails if a fixed variant creates more than one.
 */
@SpringBootTest(properties = {"logging.level.root=WARN", "spring.main.banner-mode=off"})
@Import(ReservationTestcontainers.class)
class DoubleSubmitDemo {

    private static final int PARALLEL = 50;

    @Autowired
    ReservationService service;

    @Autowired
    IdempotencyGuard guard;

    @Autowired
    OutboxReservationCreator creator;

    @Autowired
    ReservationRepository reservations;

    @Autowired
    JdbcClient jdbc;

    @Test
    void printBeforeAndAfter() throws Exception {
        NewReservation naiveRequest = request();
        DoubleSubmitTest.parallel(PARALLEL, i -> () -> service.createWithoutIdempotencyCheck(naiveRequest));

        NewReservation fixedRequest = request();
        List<ReservationView> fixed = DoubleSubmitTest.parallel(PARALLEL,
                i -> () -> service.createIdempotently(fixedRequest.idempotencyKey(), fixedRequest));

        IdempotencyGuard noRedis = new IdempotencyGuard(DoubleSubmitTest.unreachableRedis(), reservations,
                JsonMapper.builder().build(), Duration.ofSeconds(30), Duration.ofHours(24), Duration.ofSeconds(5));
        NewReservation redisDownRequest = request();
        List<ReservationView> redisDown = DoubleSubmitTest.parallel(PARALLEL,
                i -> () -> noRedis.execute(redisDownRequest.idempotencyKey(), () -> creator.create(redisDownRequest)));

        System.out.printf("%n=== DOUBLE SUBMIT (failure mode 2): %d parallel requests with ONE Idempotency-Key ===%n%n", PARALLEL);
        System.out.printf("%-44s %22s %20s%n", "strategy", "reservations created", "same response");
        System.out.printf("%-44s %22d %20s%n", "BEFORE  key ignored", count(naiveRequest), "-");
        System.out.printf("%-44s %22d %17d/%d%n", "AFTER   Redis SET NX + Postgres UNIQUE", count(fixedRequest),
                same(fixed), PARALLEL);
        System.out.printf("%-44s %22d %17d/%d%n", "AFTER   Redis DOWN, Postgres UNIQUE only", count(redisDownRequest),
                same(redisDown), PARALLEL);
        System.out.println("\nRead it: one user clicking 'Book' 50 times (or a client retrying after timeouts)");
        System.out.println("must produce ONE reservation and one charge. Redis only makes the check fast;");
        System.out.println("the Postgres unique constraint keeps it correct when Redis is gone.\n");

        assertThat(count(fixedRequest)).isEqualTo(1);
        assertThat(count(redisDownRequest)).isEqualTo(1);
    }

    private static NewReservation request() {
        return new NewReservation(UUID.randomUUID(), UUID.randomUUID(), 2500, "demo-" + UUID.randomUUID());
    }

    private int count(NewReservation request) {
        return jdbc.sql("SELECT count(*) FROM reservation WHERE user_id = :u").param("u", request.userId())
                .query(Integer.class).single();
    }

    private static long same(List<ReservationView> responses) {
        UUID first = responses.getFirst().id();
        return responses.stream().filter(r -> r.id().equals(first)).count();
    }
}
