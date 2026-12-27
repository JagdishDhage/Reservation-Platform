package com.reservationplatform.inventory.cache;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

import com.reservationplatform.inventory.InventoryTestcontainers;
import com.reservationplatform.inventory.UnreachableRedis;
import com.reservationplatform.inventory.hold.ConcurrentCalls;
import com.reservationplatform.inventory.hold.HoldStrategy;
import com.reservationplatform.inventory.slot.SlotRepository;
import com.reservationplatform.inventory.slot.SlotService;
import com.reservationplatform.inventory.slot.SlotView;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/** Cache-aside for GET /slots/{id} on real Redis and Postgres (Redis job 2, failure mode 6). */
@SpringBootTest
@Import(InventoryTestcontainers.class)
class SlotCacheTest {

    @Autowired
    SlotService slots;

    @Autowired
    SlotRepository repository;

    @Autowired
    HoldStrategy hold;

    @Autowired
    StampedeProtectedSlotViewCache fixed;

    @Autowired
    NaiveSlotViewCache naive;

    @Autowired
    Counter slotViewDbLoads;

    @Autowired
    StringRedisTemplate redis;

    @Autowired
    TransactionTemplate transactions;

    @Autowired
    JdbcClient jdbc;

    @Test
    void aCachedSlotIsServedWithoutAskingPostgresAgain() {
        SlotView slot = slots.create(3);
        double before = slotViewDbLoads.count();

        for (int i = 0; i < 10; i++) {
            assertThat(slots.get(slot.id())).isEqualTo(slot);
        }

        assertThat(slotViewDbLoads.count() - before).isEqualTo(1.0);
    }

    @Test
    void holdsAndReleasesEvictTheCopySoTheNextReadIsFresh() {
        SlotView slot = slots.create(3);
        slots.get(slot.id()); // now cached
        UUID reservationId = UUID.randomUUID();

        hold.hold(slot.id(), reservationId);
        assertThat(slots.get(slot.id())).extracting(SlotView::available, SlotView::activeHolds).containsExactly(2, 1);

        slots.release(slot.id(), reservationId);
        assertThat(slots.get(slot.id())).extracting(SlotView::available, SlotView::activeHolds).containsExactly(3, 0);
    }

    @Test
    void aMissingSlotIsCachedAsMissingByTheFixedCacheButNotByTheNaiveOne() {
        UUID unknown = UUID.randomUUID();
        double before = slotViewDbLoads.count();
        for (int i = 0; i < 10; i++) {
            assertThat(fixed.get(unknown)).isEmpty();
        }
        assertThat(slotViewDbLoads.count() - before).as("fixed: negative cache").isEqualTo(1.0);

        UUID otherUnknown = UUID.randomUUID();
        before = slotViewDbLoads.count();
        for (int i = 0; i < 10; i++) {
            assertThat(naive.get(otherUnknown)).isEmpty();
        }
        assertThat(slotViewDbLoads.count() - before).as("naive: every request").isEqualTo(10.0);
    }

    @Test
    void whenAHotKeyExpiresUnder200ConcurrentReadersSingleFlightQueriesPostgresAtMostTwice() throws Exception {
        SlotView fixedSlot = slots.create(5);
        SlotView naiveSlot = slots.create(5);

        long fixedLoads = loadsDuringStampede(fixed, fixedSlot.id());
        long naiveLoads = loadsDuringStampede(naive, naiveSlot.id());

        assertThat(fixedLoads).as("fixed: one rebuild (two if the 500 ms wait ran out)").isBetween(1L, 2L);
        assertThat(naiveLoads).as("naive: (nearly) every one of the 200 readers queries Postgres").isGreaterThan(150L);
    }

    @Test
    void theFixedCacheSpreadsExpiryTimesWithJitter() {
        List<Long> ttlsMillis = IntStream.range(0, 30).mapToObj(i -> {
            SlotView slot = slots.create(1);
            fixed.get(slot.id());
            return redis.getExpire(SlotViewStore.key(slot.id()), java.util.concurrent.TimeUnit.MILLISECONDS);
        }).toList();

        assertThat(ttlsMillis).allMatch(ttl -> ttl >= 23_000 && ttl <= 36_000);
        assertThat(ttlsMillis.stream().distinct().count()).as("not all the same").isGreaterThan(20);
    }

    @Test
    void withRedisDownTheCacheIsSkippedAndPostgresAnswers() {
        SlotView slot = slots.create(4);
        StringRedisTemplate down = UnreachableRedis.template();
        Counter loads = new SimpleMeterRegistry().counter("loads");
        SlotViewCache cacheWithoutRedis = new StampedeProtectedSlotViewCache(new SlotViewStore(down, new SimpleMeterRegistry()), down, repository,
                loads, Duration.ofMillis(500));

        Optional<SlotView> view = cacheWithoutRedis.get(slot.id());

        assertThat(view).contains(slot);
        assertThat(cacheWithoutRedis.get(UUID.randomUUID())).isEmpty();
        assertThat(loads.count()).isEqualTo(2.0);
    }

    /**
     * Drops the key (as if it expired), then releases 200 readers at once. Returns the Postgres reads.
     *
     * <p>Postgres is made slow on purpose for 300 ms (a table lock blocks every SELECT on slot), as
     * a slow query under load would be. Without it, the first rebuild can finish within a
     * millisecond and the outcome depends on thread timing (the test flaked: 6 naive loads in one
     * run). With it, every reader arrives while the entry is still missing: that is the stampede
     * window, made wide enough to be deterministic. 300 ms is below the fixed cache's 500 ms wait.
     */
    private long loadsDuringStampede(SlotViewCache cache, UUID slotId) throws Exception {
        cache.get(slotId);
        cache.evict(slotId);
        double before = slotViewDbLoads.count();
        CountDownLatch locked = new CountDownLatch(1);
        CompletableFuture<Void> slowPostgres = CompletableFuture.runAsync(() -> transactions.executeWithoutResult(tx -> {
            jdbc.sql("LOCK TABLE slot IN ACCESS EXCLUSIVE MODE").update();
            locked.countDown();
            sleep(Duration.ofMillis(300));
        }));
        locked.await();
        List<Optional<SlotView>> answers = ConcurrentCalls.run(200, i -> cache.get(slotId));
        slowPostgres.get();
        assertThat(answers).allMatch(Optional::isPresent);
        return (long) (slotViewDbLoads.count() - before);
    }

    private static void sleep(Duration duration) {
        try {
            Thread.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
