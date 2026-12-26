package com.reservationplatform.inventory.hold;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;

import com.reservationplatform.inventory.InventoryTestcontainers;
import com.reservationplatform.inventory.slot.SlotService;
import com.reservationplatform.inventory.slot.SlotView;

/**
 * EXPERIMENT: a Redis lock around the naive code. It looks like it works, until the lock
 * holder pauses for longer than the lock's TTL.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(InventoryTestcontainers.class)
class RedisLockExperimentTest {

    @Autowired
    SlotService slots;

    @Autowired
    NaiveReadThenWriteHoldStrategy naive;

    @Autowired
    StringRedisTemplate redis;

    @Test
    void withNoPausesTheLockSerializesRequestsAndLooksCorrect() throws Exception {
        RedisLockHoldStrategy lock = new RedisLockHoldStrategy(
                redis, naive, Duration.ofSeconds(2), Duration.ofSeconds(30), () -> { });
        SlotView slot = slots.create(1);

        List<HoldResult> results = ConcurrentCalls.run(200, i -> lock.hold(slot.id(), UUID.randomUUID()));

        // This is why the lock is tempting: in the happy case it gives the right answer.
        assertThat(results.stream().filter(HoldResult.HELD::equals).count()).isEqualTo(1);
    }

    @Test
    void whenTheHolderPausesLongerThanTheTtlTwoRequestsWinTheLastSeat() throws Exception {
        Duration ttl = Duration.ofMillis(200);
        CountDownLatch firstHolderIsInside = new CountDownLatch(1);
        // Pause ONLY the first holder, for 3x the TTL: like a long GC pause right after it has
        // read "available = 1" and before it writes. The lock expires while it sleeps.
        Runnable pauseFirstHolderOnly = new Runnable() {
            private boolean first = true;

            @Override
            public synchronized void run() {
                if (first) {
                    first = false;
                    firstHolderIsInside.countDown();
                    sleep(ttl.multipliedBy(3));
                }
            }
        };
        RedisLockHoldStrategy lock = new RedisLockHoldStrategy(
                redis, naive, ttl, Duration.ofSeconds(5), pauseFirstHolderOnly);
        SlotView slot = slots.create(1);

        CompletableFuture<HoldResult> pausedHolder =
                CompletableFuture.supplyAsync(() -> lock.hold(slot.id(), UUID.randomUUID()));
        assertThat(firstHolderIsInside.await(5, TimeUnit.SECONDS)).isTrue();
        // The second request spins on the lock until the TTL frees it, then reads available = 1
        // too (the paused holder has not written yet), and takes the seat.
        HoldResult second = lock.hold(slot.id(), UUID.randomUUID());
        HoldResult first = pausedHolder.get(5, TimeUnit.SECONDS);

        assertThat(first).isEqualTo(HoldResult.HELD);
        assertThat(second).isEqualTo(HoldResult.HELD);
        SlotView after = slots.get(slot.id());
        assertThat(after.activeHolds()).as("capacity 1, but 2 holds: oversold").isEqualTo(2);
    }

    private static void sleep(Duration duration) {
        try {
            Thread.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
