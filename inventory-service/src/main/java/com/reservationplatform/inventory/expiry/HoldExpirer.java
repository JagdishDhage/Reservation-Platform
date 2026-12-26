package com.reservationplatform.inventory.expiry;

import java.time.Clock;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

import com.reservationplatform.common.outbox.OutboxWriter;
import com.reservationplatform.inventory.messaging.Events;
import com.reservationplatform.inventory.messaging.Topics;
import com.reservationplatform.inventory.slot.SlotRepository;

/**
 * The safety net: releases unpaid holds that outlived {@code expires_at}, and announces each with
 * {@code SlotReleased(reason=EXPIRED)} so the orchestrator can close the reservation.
 *
 * <p>It catches every way a seat can get stuck that the saga itself cannot see: compensation that
 * gave up (COMPENSATION_FAILED), a payment answer that never came, a bug. Without it, each of
 * those leaks a seat forever.
 *
 * <p>Per batch, one transaction: pick due HELD holds with {@code FOR UPDATE SKIP LOCKED} (so two
 * instances never pick the same hold and never wait on each other), then for each one release it
 * with the same conditional UPDATE the compensation uses. A hold that was confirmed or released a
 * moment ago no longer matches {@code status = 'HELD'}, so expiry and compensation can never both
 * give the same seat back.
 */
public class HoldExpirer {

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final SlotRepository slots;
    private final OutboxWriter outbox;
    private final Clock clock;
    private final int batchSize;

    public HoldExpirer(JdbcClient jdbc, TransactionTemplate tx, SlotRepository slots, OutboxWriter outbox,
                       Clock clock, int batchSize) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.slots = slots;
        this.outbox = outbox;
        this.clock = clock;
        this.batchSize = batchSize;
    }

    /** Releases up to one batch of expired holds. Returns how many seats were given back. */
    public int releaseExpiredBatch() {
        Integer released = tx.execute(status -> {
            List<DueHold> due = jdbc.sql("""
                            SELECT reservation_id, slot_id FROM slot_hold
                            WHERE status = 'HELD' AND expires_at <= :now
                            ORDER BY expires_at
                            LIMIT :batchSize
                            FOR UPDATE SKIP LOCKED
                            """)
                    .param("now", OffsetDateTime.now(clock).withOffsetSameInstant(ZoneOffset.UTC))
                    .param("batchSize", batchSize)
                    .query((rs, rowNum) -> new DueHold(rs.getObject("reservation_id", UUID.class),
                            rs.getObject("slot_id", UUID.class)))
                    .list();
            int count = 0;
            for (DueHold hold : due) {
                if (slots.markHoldReleased(hold.slotId(), hold.reservationId()) == 1) {
                    slots.incrementAvailable(hold.slotId());
                    outbox.append(Topics.INVENTORY_EVENTS, Events.SLOT_RELEASED, hold.reservationId(),
                            new Events.SlotReleased(hold.reservationId(), hold.slotId(), Events.REASON_EXPIRED, true));
                    count++;
                }
            }
            return count;
        });
        return released == null ? 0 : released;
    }

    private record DueHold(UUID reservationId, UUID slotId) {
    }
}
