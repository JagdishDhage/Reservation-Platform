package com.reservationplatform.inventory.cache;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

import com.reservationplatform.inventory.InventoryTestcontainers;
import com.reservationplatform.inventory.hold.ConcurrentCalls;
import com.reservationplatform.inventory.slot.SlotService;
import com.reservationplatform.inventory.slot.SlotView;

import io.micrometer.core.instrument.Counter;

/**
 * {@code make demo-cache-stampede}: 1000 readers hit one hot slot at the moment its cache entry
 * expires. Prints how many of them went to Postgres, naive cache vs stampede-protected cache.
 *
 * <p>Two scenarios, because the damage depends on how long one rebuild takes:
 * <ul>
 *   <li><b>fast Postgres</b>: the query answers in about a millisecond. The first rebuild often
 *       finishes before most readers arrive, so the naive count varies a lot between rounds.</li>
 *   <li><b>slow Postgres (300 ms)</b>: a table lock blocks every SELECT on {@code slot} for 300 ms,
 *       as a slow query or an overloaded database would. Every reader arrives while the entry is
 *       missing. This is the case a stampede makes worse: the busier the database, the bigger.</li>
 * </ul>
 *
 * <p>Not named *Test, so {@code make test} skips it. It asserts at the end that the fixed cache
 * rebuilt the entry with at most 2 Postgres reads per round.
 */
@SpringBootTest(properties = {"logging.level.root=WARN", "spring.main.banner-mode=off"})
@Import(InventoryTestcontainers.class)
class CacheStampedeDemo {

    private static final int READERS = 1000;
    private static final int ROUNDS = 3;
    private static final String ROW = "%-34s %-6s %5d %9d %8d %8d %8d%n";
    private static final long SLOW_POSTGRES_MS = 300;

    @Autowired
    SlotService slots;

    @Autowired
    NaiveSlotViewCache naive;

    @Autowired
    StampedeProtectedSlotViewCache fixed;

    @Autowired
    Counter slotViewDbLoads;

    @Autowired
    StringRedisTemplate redis;

    @Autowired
    TransactionTemplate transactions;

    @Autowired
    JdbcClient jdbc;

    @Test
    void printBeforeAndAfter() throws Exception {
        System.out.printf("%n=== CACHE STAMPEDE (failure mode 6): %d concurrent readers, hot key expires, real Redis 7 + Postgres 16 ===%n%n",
                READERS);
        // Warm-up (not printed): JIT, connection pools and thread start-up would skew round 1.
        stampede(fixed, false);
        stampede(naive, false);

        long fixedMax = 0;
        for (boolean slow : new boolean[] {false, true}) {
            System.out.printf("%n-- %s --%n", slow ? "slow Postgres: every SELECT blocked for " + SLOW_POSTGRES_MS + " ms"
                    : "fast Postgres: query answers in about 1 ms");
            System.out.printf("%-34s %-6s %5s %9s %8s %8s %8s%n", "cache", "round", "readers", "pg loads", "p50 ms",
                    "p99 ms", "max ms");
            long naiveTotal = 0;
            long fixedTotal = 0;
            for (int round = 1; round <= ROUNDS; round++) {
                naiveTotal += print("BEFORE  naive cache-aside", round, stampede(naive, slow));
            }
            for (int round = 1; round <= ROUNDS; round++) {
                long loads = print("AFTER   single-flight + jitter", round, stampede(fixed, slow));
                fixedTotal += loads;
                fixedMax = Math.max(fixedMax, loads);
            }
            System.out.printf("Postgres loads per expiry, mean of %d rounds: naive = %.1f, fixed = %.1f%n", ROUNDS,
                    naiveTotal / (double) ROUNDS, fixedTotal / (double) ROUNDS);
        }

        System.out.println();
        System.out.println("Read it: 'pg loads' = Postgres queries made to rebuild ONE expired key. Naive: every reader");
        System.out.println("that misses queries Postgres; how many miss depends on how long the rebuild takes. Fixed:");
        System.out.println("one reader rebuilds, the others wait for its result, however slow Postgres is.");
        System.out.println("Latency is per read, including waits for the pool of 10 Postgres connections.\n");

        assertThat(fixedMax).as("single-flight: one rebuild, two if the 500 ms wait ran out").isBetween(1L, 2L);
    }

    /** Caches the slot, makes the entry expire, then releases all readers at once. */
    private Result stampede(SlotViewCache cache, boolean slowPostgres) throws Exception {
        SlotView slot = slots.create(50);
        UUID id = slot.id();
        cache.get(id);
        redis.expire(SlotViewStore.key(id), 1, TimeUnit.MILLISECONDS);
        while (Boolean.TRUE.equals(redis.hasKey(SlotViewStore.key(id)))) {
            Thread.onSpinWait();
        }

        double before = slotViewDbLoads.count();
        CompletableFuture<Void> lock = slowPostgres ? blockSlotReads() : CompletableFuture.completedFuture(null);
        List<Long> nanos = ConcurrentCalls.run(READERS, i -> {
            long start = System.nanoTime();
            Optional<SlotView> view = cache.get(id);
            long took = System.nanoTime() - start;
            if (view.isEmpty()) {
                throw new IllegalStateException("reader got no slot");
            }
            return took;
        });
        lock.get();
        long loads = (long) (slotViewDbLoads.count() - before);
        long[] sorted = nanos.stream().mapToLong(Long::longValue).sorted().toArray();
        return new Result(loads, millis(percentile(sorted, 50)), millis(percentile(sorted, 99)),
                millis(sorted[sorted.length - 1]));
    }

    /** Holds a table lock for SLOW_POSTGRES_MS; returns once the lock is taken. */
    private CompletableFuture<Void> blockSlotReads() throws InterruptedException {
        CountDownLatch locked = new CountDownLatch(1);
        CompletableFuture<Void> done = CompletableFuture.runAsync(() -> transactions.executeWithoutResult(tx -> {
            jdbc.sql("LOCK TABLE slot IN ACCESS EXCLUSIVE MODE").update();
            locked.countDown();
            try {
                Thread.sleep(SLOW_POSTGRES_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
        locked.await();
        return done;
    }

    private static long print(String label, int round, Result result) {
        System.out.printf(ROW, label, String.valueOf(round), READERS, result.loads(), result.p50(), result.p99(), result.max());
        return result.loads();
    }

    private static long percentile(long[] sorted, int p) {
        int index = (int) Math.ceil(p / 100.0 * sorted.length) - 1;
        return sorted[Math.max(0, Math.min(index, sorted.length - 1))];
    }

    private static long millis(long nanos) {
        return TimeUnit.NANOSECONDS.toMillis(nanos);
    }

    private record Result(long loads, long p50, long p99, long max) {
    }

}
