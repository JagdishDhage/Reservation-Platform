package com.reservationplatform.inventory.guard;

import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;

import com.reservationplatform.inventory.hold.ConditionalUpdateHoldStrategy;
import com.reservationplatform.inventory.hold.HoldResult;
import com.reservationplatform.inventory.hold.HoldStrategy;

import io.micrometer.core.instrument.Counter;

/**
 * The fixed hold with the capacity guard in front: ask the guard first, and only when it does not
 * say "full" run the conditional UPDATE (which alone decides).
 *
 * <p>One detail: a retried hold for a reservation that ALREADY holds a seat must still answer
 * ALREADY_HELD, even on a full slot. So before turning a request away, the guard path checks the
 * reservation's own row in {@code slot_hold} (a primary-key read that does not touch the busy
 * slot row).
 */
public class GuardedHoldStrategy implements HoldStrategy {

    private final CapacityGuard guard;
    private final ConditionalUpdateHoldStrategy decider;
    private final JdbcClient jdbc;
    private final Counter rejectedEarly;

    public GuardedHoldStrategy(CapacityGuard guard, ConditionalUpdateHoldStrategy decider, JdbcClient jdbc,
                               Counter rejectedEarly) {
        this.guard = guard;
        this.decider = decider;
        this.jdbc = jdbc;
        this.rejectedEarly = rejectedEarly;
    }

    @Override
    public HoldResult hold(UUID slotId, UUID reservationId) {
        if (guard.saysFull(slotId)) {
            if (alreadyHolds(reservationId)) {
                return HoldResult.ALREADY_HELD;
            }
            rejectedEarly.increment();
            return HoldResult.NO_SLOT;
        }
        return decider.hold(slotId, reservationId);
    }

    private boolean alreadyHolds(UUID reservationId) {
        return jdbc.sql("SELECT EXISTS (SELECT 1 FROM slot_hold WHERE reservation_id = :id AND status <> 'RELEASED')")
                .param("id", reservationId).query(Boolean.class).single();
    }
}
