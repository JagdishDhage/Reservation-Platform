package com.reservationplatform.inventory.hold;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiFunction;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;

import com.reservationplatform.inventory.InventoryTestcontainers;
import com.reservationplatform.inventory.slot.SlotService;
import com.reservationplatform.inventory.slot.SlotView;

/**
 * {@code make demo-last-slot-race}: prints a human-readable before/after table.
 *
 * <p>Not named *Test, so the normal {@code make test} run skips it; the make target selects it
 * explicitly. It still asserts at the end that the FIXED strategy never oversold.
 */
@SpringBootTest(properties = {"logging.level.root=WARN", "spring.main.banner-mode=off"})
@Import(InventoryTestcontainers.class)
class LastSlotRaceDemo {

    private static final int THREADS = 200;
    private static final int ROUNDS = 3;
    private static final String ROW = "%-38s %8d %6d %8d %9d  %s%n";

    @Autowired
    SlotService slots;

    @Autowired
    ConditionalUpdateHoldStrategy fixed;

    @Autowired
    NaiveReadThenWriteHoldStrategy naive;

    @Autowired
    StringRedisTemplate redis;

    @Test
    void printBeforeAndAfter() throws Exception {
        System.out.printf("%n=== LAST-SLOT RACE (failure mode 4): %d concurrent hold requests per round, real Postgres 16 ===%n%n",
                THREADS);
        System.out.printf("%-38s %8s %6s %8s %9s  %s%n", "strategy", "capacity", "round", "winners", "oversold",
                "invariant: available + holds = capacity");

        int naiveOversold = 0;
        int fixedOversold = 0;
        for (int capacity : new int[] {1, 10}) {
            for (int round = 1; round <= ROUNDS; round++) {
                naiveOversold += race("BEFORE  naive read-then-write", capacity, round, naive::hold);
            }
            for (int round = 1; round <= ROUNDS; round++) {
                fixedOversold += race("AFTER   conditional UPDATE", capacity, round, fixed::hold);
            }
        }

        RedisLockHoldStrategy lock = new RedisLockHoldStrategy(
                redis, naive, Duration.ofSeconds(2), Duration.ofSeconds(30), () -> { });
        race("EXPERIMENT redis lock, no pause", 1, 1, lock::hold);
        pausedHolderRace();

        System.out.printf("%nTOTAL oversold seats: naive = %d, fixed = %d%n", naiveOversold, fixedOversold);
        System.out.println("Read it: 'winners' = hold calls that returned HELD. 'oversold' = active holds - capacity.");
        System.out.println("The naive rows break the invariant; the fixed rows never do, in any round.\n");

        assertThat(fixedOversold).as("the fix must never oversell").isZero();
    }

    /** Runs one round and prints it. Returns the number of oversold seats. */
    private int race(String label, int capacity, int round, BiFunction<UUID, UUID, HoldResult> hold)
            throws Exception {
        SlotView slot = slots.create(capacity);
        List<HoldResult> results = ConcurrentCalls.run(THREADS, i -> hold.apply(slot.id(), UUID.randomUUID()));
        return print(label, slot.id(), round, results.stream().filter(HoldResult.HELD::equals).count());
    }

    /** The lock holder pauses past the TTL after reading available = 1 (simulated GC pause). */
    private void pausedHolderRace() throws Exception {
        Duration ttl = Duration.ofMillis(200);
        Runnable pauseFirstHolderOnly = new Runnable() {
            private boolean first = true;

            @Override
            public synchronized void run() {
                if (first) {
                    first = false;
                    try {
                        Thread.sleep(ttl.multipliedBy(3));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
        };
        RedisLockHoldStrategy lock = new RedisLockHoldStrategy(redis, naive, ttl, Duration.ofSeconds(5),
                pauseFirstHolderOnly);
        SlotView slot = slots.create(1);

        CompletableFuture<HoldResult> paused = CompletableFuture.supplyAsync(() -> lock.hold(slot.id(), UUID.randomUUID()));
        Thread.sleep(50); // let the first request take the lock and start its pause
        HoldResult second = lock.hold(slot.id(), UUID.randomUUID());
        long winners = (paused.get() == HoldResult.HELD ? 1 : 0) + (second == HoldResult.HELD ? 1 : 0);
        print("EXPERIMENT redis lock, holder paused", slot.id(), 1, winners);
    }

    private int print(String label, UUID slotId, int round, long winners) {
        SlotView after = slots.get(slotId);
        int oversold = Math.max(0, after.activeHolds() - after.capacity());
        boolean ok = after.available() + after.activeHolds() == after.capacity();
        String invariant = ok ? "OK" : "BROKEN (" + after.available() + " + " + after.activeHolds()
                + " != " + after.capacity() + ")";
        System.out.printf(ROW, label, after.capacity(), round, winners, oversold, invariant);
        return oversold;
    }
}
