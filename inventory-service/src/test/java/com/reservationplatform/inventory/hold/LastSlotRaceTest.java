package com.reservationplatform.inventory.hold;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

import com.reservationplatform.inventory.InventoryTestcontainers;
import com.reservationplatform.inventory.slot.SlotService;
import com.reservationplatform.inventory.slot.SlotView;

/**
 * Failure mode 4, proven on a real Postgres: the naive hold oversells, the conditional
 * UPDATE never does.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(InventoryTestcontainers.class)
class LastSlotRaceTest {

    private static final int THREADS = 200;
    private static final int MAX_NAIVE_ROUNDS = 10;

    @Autowired
    SlotService slots;

    @Autowired
    ConditionalUpdateHoldStrategy fixed;

    @Autowired
    NaiveReadThenWriteHoldStrategy naive;

    @Test
    void fixedCapacityOneWith200ConcurrentRequestsHasExactlyOneWinner() throws Exception {
        SlotView slot = slots.create(1);

        List<HoldResult> results = ConcurrentCalls.run(THREADS, i -> fixed.hold(slot.id(), UUID.randomUUID()));

        assertThat(count(results, HoldResult.HELD)).isEqualTo(1);
        assertThat(count(results, HoldResult.NO_SLOT)).isEqualTo(THREADS - 1);
        assertInvariantHolds(slot.id());
    }

    @Test
    void fixedCapacityNWith200ConcurrentRequestsHasExactlyNWinners() throws Exception {
        int capacity = 25;
        SlotView slot = slots.create(capacity);

        List<HoldResult> results = ConcurrentCalls.run(THREADS, i -> fixed.hold(slot.id(), UUID.randomUUID()));

        assertThat(count(results, HoldResult.HELD)).isEqualTo(capacity);
        assertThat(count(results, HoldResult.NO_SLOT)).isEqualTo(THREADS - capacity);
        SlotView after = slots.get(slot.id());
        assertThat(after.available()).isZero();
        assertThat(after.activeHolds()).isEqualTo(capacity);
    }

    /**
     * This test asserts the BUG exists. If it ever fails, the naive demo stopped demonstrating.
     *
     * <p>A race is probabilistic: one round can happen to serialize and show 1 winner (observed
     * on a cold JVM). So the test tries up to {@link #MAX_NAIVE_ROUNDS} fresh slots and passes as
     * soon as one is oversold.
     */
    @Test
    void naiveCapacityOneWith200ConcurrentRequestsOversells() throws Exception {
        SlotView slot;
        long winners;
        int round = 0;
        do {
            SlotView candidate = slots.create(1);
            List<HoldResult> results =
                    ConcurrentCalls.run(THREADS, i -> naive.hold(candidate.id(), UUID.randomUUID()));
            slot = candidate;
            winners = count(results, HoldResult.HELD);
            round++;
        } while (winners <= 1 && round < MAX_NAIVE_ROUNDS);

        assertThat(winners).as("naive code should oversell a capacity-1 slot").isGreaterThan(1);
        SlotView after = slots.get(slot.id());
        // The CHECK (available >= 0) constraint never fired: every racer wrote 0.
        assertThat(after.available()).isZero();
        assertThat(after.activeHolds()).isEqualTo((int) winners);
        assertThat(after.available() + after.activeHolds()).isGreaterThan(after.capacity());
    }

    @Test
    void fixedSameReservationRetried50TimesConcurrentlyTakesOnlyOneSeat() throws Exception {
        SlotView slot = slots.create(5);
        UUID reservationId = UUID.randomUUID();

        List<HoldResult> results = ConcurrentCalls.run(50, i -> fixed.hold(slot.id(), reservationId));

        assertThat(count(results, HoldResult.HELD)).isEqualTo(1);
        assertThat(count(results, HoldResult.ALREADY_HELD)).isEqualTo(49);
        SlotView after = slots.get(slot.id());
        assertThat(after.available()).isEqualTo(4);
        assertThat(after.activeHolds()).isEqualTo(1);
    }

    @Test
    void fixedRetryAfterSoldOutStillAnswersAlreadyHeld() {
        SlotView slot = slots.create(1);
        UUID reservationId = UUID.randomUUID();

        assertThat(fixed.hold(slot.id(), reservationId)).isEqualTo(HoldResult.HELD);
        assertThat(fixed.hold(slot.id(), reservationId)).isEqualTo(HoldResult.ALREADY_HELD);
        assertThat(fixed.hold(slot.id(), UUID.randomUUID())).isEqualTo(HoldResult.NO_SLOT);
    }

    @Test
    void fixedUnknownSlotIsReportedAsNotFound() {
        assertThat(fixed.hold(UUID.randomUUID(), UUID.randomUUID())).isEqualTo(HoldResult.SLOT_NOT_FOUND);
    }

    @Test
    void invariantHoldsUnderConcurrentHoldsAndReleases() throws Exception {
        int capacity = 10;
        SlotView slot = slots.create(capacity);
        List<UUID> reservations = IntStream.range(0, capacity).mapToObj(i -> UUID.randomUUID()).toList();
        reservations.forEach(r -> fixed.hold(slot.id(), r));

        // Release the 10 holders while 100 newcomers try to grab the freed seats.
        ConcurrentCalls.<Object>run(110, i -> i < capacity
                ? slots.release(slot.id(), reservations.get(i))
                : fixed.hold(slot.id(), UUID.randomUUID()));

        assertInvariantHolds(slot.id());
    }

    private void assertInvariantHolds(UUID slotId) {
        SlotView slot = slots.get(slotId);
        assertThat(slot.available() + slot.activeHolds())
                .as("available + activeHolds must equal capacity")
                .isEqualTo(slot.capacity());
    }

    private static long count(List<HoldResult> results, HoldResult wanted) {
        return results.stream().filter(wanted::equals).count();
    }
}
