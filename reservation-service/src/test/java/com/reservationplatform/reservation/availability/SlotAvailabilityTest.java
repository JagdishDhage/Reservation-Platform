package com.reservationplatform.reservation.availability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.web.client.RestClient;

import com.reservationplatform.reservation.availability.SlotAvailability.Answer;

import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/**
 * Failure mode 8, the guards one by one, against a real HTTP server that the test makes slow.
 * Same settings as production (500 ms timeout, window 20, 10 calls minimum, 50%, bulkhead 20),
 * except the breaker stays open 1 s instead of 5 s so the test is quick.
 */
class SlotAvailabilityTest {

    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final AvailabilityConfig config = new AvailabilityConfig();
    private FakeInventory inventory;
    private CircuitBreaker breaker;
    private SlotAvailability resilient;

    @BeforeEach
    void setUp() throws Exception {
        inventory = new FakeInventory();
        breaker = config.circuitBreakerRegistry(meters, 20, 10, 50, Duration.ofSeconds(1), 3).circuitBreaker("inventory");
        Bulkhead bulkhead = config.bulkheadRegistry(meters, 20).bulkhead("inventory");
        resilient = new ResilientSlotAvailability(new InventoryHttpClient(
                AvailabilityConfig.restClient(RestClient.builder(), inventory.baseUrl(), Duration.ofMillis(500))), bulkhead, breaker, meters);
    }

    @AfterEach
    void tearDown() {
        inventory.close();
    }

    @Test
    void answersSeatsFullAndUnknownSlot() {
        inventory.answers(3);
        assertThat(resilient.check(UUID.randomUUID())).isEqualTo(Answer.HAS_SEATS);
        inventory.answers(0);
        assertThat(resilient.check(UUID.randomUUID())).isEqualTo(Answer.FULL);

        inventory.answersStatus(404);
        for (int i = 0; i < 15; i++) {
            assertThat(resilient.check(UUID.randomUUID())).isEqualTo(Answer.UNKNOWN);
        }
        assertThat(breaker.getState()).as("404 is a normal answer, not a sick inventory").isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void timeoutGivesUpAfter500Milliseconds() {
        inventory.slow(Duration.ofSeconds(3));

        long start = System.nanoTime();
        Answer answer = resilient.check(UUID.randomUUID());
        long tookMillis = (System.nanoTime() - start) / 1_000_000;

        assertThat(answer).isEqualTo(Answer.UNKNOWN);
        assertThat(tookMillis).isBetween(450L, 1500L);
    }

    @Test
    void breakerOpensAfterTimeoutsFailsFastThenRecoversWhenInventoryHeals() {
        inventory.slow(Duration.ofSeconds(3));
        for (int i = 0; i < 10; i++) {
            resilient.check(UUID.randomUUID());
        }
        assertThat(breaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);

        // Open: no call reaches inventory, and the answer is instant.
        int callsBefore = inventory.calls.get();
        long start = System.nanoTime();
        for (int i = 0; i < 50; i++) {
            assertThat(resilient.check(UUID.randomUUID())).isEqualTo(Answer.UNKNOWN);
        }
        assertThat((System.nanoTime() - start) / 1_000_000).as("50 calls while open").isLessThan(200);
        assertThat(inventory.calls.get()).isEqualTo(callsBefore);

        // Inventory heals; after 1 s the breaker lets 3 trial calls through, and they close it.
        inventory.slow(Duration.ZERO);
        inventory.answers(4);
        await().atMost(Duration.ofSeconds(3)).until(() -> breaker.getState() == CircuitBreaker.State.HALF_OPEN);
        for (int i = 0; i < 3; i++) {
            assertThat(resilient.check(UUID.randomUUID())).isEqualTo(Answer.HAS_SEATS);
        }
        assertThat(breaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void bulkheadLetsAtMost20CallsReachInventoryAtOnce() throws Exception {
        inventory.slow(Duration.ofMillis(300)); // slow, but under the timeout
        List<Answer> answers = concurrently(40, () -> resilient.check(UUID.randomUUID()));

        assertThat(inventory.maxInFlight.get()).isLessThanOrEqualTo(20);
        assertThat(answers).filteredOn(a -> a == Answer.HAS_SEATS).hasSizeLessThanOrEqualTo(20);
        assertThat(meters.counter("reservation.availability.fallback", "reason", "bulkhead_full").count())
                .as("the others got the fallback at once instead of waiting").isGreaterThanOrEqualTo(20);
    }

    @Test
    void theNaiveClientHasNoTimeoutAndWaitsAsLongAsInventoryTakes() {
        SlotAvailability naive = new NaiveSlotAvailability(new InventoryHttpClient(
                AvailabilityConfig.restClient(RestClient.builder(), inventory.baseUrl(), null)));
        inventory.slow(Duration.ofSeconds(2));

        long start = System.nanoTime();
        Answer answer = naive.check(UUID.randomUUID());

        assertThat(answer).isEqualTo(Answer.HAS_SEATS);
        assertThat((System.nanoTime() - start) / 1_000_000).isGreaterThanOrEqualTo(2000);
    }

    private static <T> List<T> concurrently(int threads, java.util.function.Supplier<T> call) throws Exception {
        CountDownLatch start = new CountDownLatch(1);
        List<Future<T>> futures = new ArrayList<>();
        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    start.await();
                    return call.get();
                }));
            }
            start.countDown();
            List<T> results = new ArrayList<>();
            for (Future<T> future : futures) {
                results.add(future.get());
            }
            return results;
        }
    }
}
