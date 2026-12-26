package com.reservationplatform.inventory.guard;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;

import com.reservationplatform.inventory.InventoryTestcontainers;
import com.reservationplatform.inventory.UnreachableRedis;
import com.reservationplatform.inventory.hold.ConcurrentCalls;
import com.reservationplatform.inventory.hold.HoldResult;
import com.reservationplatform.inventory.slot.SlotService;
import com.reservationplatform.inventory.slot.SlotView;

/**
 * The fast-path capacity guard (Redis job 5) may be wrong; Postgres still decides. The counter is
 * set wrong ON PURPOSE in both directions, and the slot's final state is checked in Postgres.
 */
@SpringBootTest
@Import(InventoryTestcontainers.class)
class CapacityGuardTest {

    @Autowired
    GuardedHoldStrategy guarded;

    @Autowired
    CapacityGuard guard;

    @Autowired
    SlotService slots;

    @Autowired
    StringRedisTemplate redis;

    @Autowired
    JdbcClient jdbc;

    @Test
    void aCounterThatIsTooHighCannotOversell_PostgresDecides() throws Exception {
        SlotView slot = slots.create(5);
        guard.forceCounter(slot.id(), 1000); // wrong on purpose: "1000 seats free"

        List<HoldResult> results = ConcurrentCalls.run(50, i -> guarded.hold(slot.id(), UUID.randomUUID()));

        assertThat(results.stream().filter(r -> r == HoldResult.HELD).count()).isEqualTo(5);
        assertThat(slots.get(slot.id())).extracting(SlotView::available, SlotView::activeHolds).containsExactly(0, 5);
    }

    @Test
    void aCounterThatIsTooLowTurnsRequestsAwayOnlyUntilTheNextReconcile() {
        SlotView slot = slots.create(5);
        guard.forceCounter(slot.id(), 0); // wrong on purpose: "sold out" while 5 seats are free

        assertThat(guarded.hold(slot.id(), UUID.randomUUID())).as("false 'full' from the guard").isEqualTo(HoldResult.NO_SLOT);
        assertThat(slots.get(slot.id()).available()).as("Postgres was not touched").isEqualTo(5);

        guard.reconcileFromPostgres();
        for (int i = 0; i < 5; i++) {
            assertThat(guarded.hold(slot.id(), UUID.randomUUID())).isEqualTo(HoldResult.HELD);
        }
        assertThat(guarded.hold(slot.id(), UUID.randomUUID())).isEqualTo(HoldResult.NO_SLOT);
        assertThat(slots.get(slot.id())).extracting(SlotView::available, SlotView::activeHolds).containsExactly(0, 5);
    }

    @Test
    void aWipedCounterIsIgnoredAndPostgresDecidesAlone() {
        SlotView slot = slots.create(2);
        redis.delete(CapacityGuard.key(slot.id()));

        assertThat(guarded.hold(slot.id(), UUID.randomUUID())).isEqualTo(HoldResult.HELD);
        assertThat(guarded.hold(slot.id(), UUID.randomUUID())).isEqualTo(HoldResult.HELD);
        assertThat(guarded.hold(slot.id(), UUID.randomUUID())).isEqualTo(HoldResult.NO_SLOT);
        assertThat(redis.hasKey(CapacityGuard.key(slot.id()))).as("adjust never creates a counter").isFalse();
    }

    @Test
    void theCounterFollowsCommittedHoldsAndReleases() {
        SlotView slot = slots.create(3);
        guard.reconcileFromPostgres();
        UUID reservationId = UUID.randomUUID();

        guarded.hold(slot.id(), reservationId);
        assertThat(counter(slot.id())).isEqualTo(2);

        slots.release(slot.id(), reservationId);
        assertThat(counter(slot.id())).isEqualTo(3);
    }

    @Test
    void onceTheGuardSaysFullItTurnsNewRequestsAwayButARetryStillGetsAlreadyHeld() {
        SlotView slot = slots.create(1);
        guard.reconcileFromPostgres();
        UUID holder = UUID.randomUUID();
        assertThat(guarded.hold(slot.id(), holder)).isEqualTo(HoldResult.HELD);
        assertThat(counter(slot.id())).isZero();

        assertThat(guarded.hold(slot.id(), UUID.randomUUID())).isEqualTo(HoldResult.NO_SLOT);
        assertThat(guarded.hold(slot.id(), holder)).isEqualTo(HoldResult.ALREADY_HELD);
    }

    @Test
    void withRedisDownTheGuardIsSkipped() {
        CapacityGuard guardWithoutRedis = new CapacityGuard(UnreachableRedis.template(), jdbc);

        assertThat(guardWithoutRedis.saysFull(UUID.randomUUID())).isFalse();
        guardWithoutRedis.adjust(UUID.randomUUID(), -1); // must not throw
        assertThat(guardWithoutRedis.reconcileFromPostgres()).isZero();
    }

    private long counter(UUID slotId) {
        return Long.parseLong(redis.opsForValue().get(CapacityGuard.key(slotId)));
    }
}
