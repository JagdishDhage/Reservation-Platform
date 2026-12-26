package com.reservationplatform.inventory.hold;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;

import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

import com.reservationplatform.inventory.slot.SlotSeatsChanged;

/**
 * NAIVE, DELIBERATELY BROKEN. Kept to demonstrate failure mode 4. Enabled only with
 * {@code demo.naive.last-slot-race=true}.
 *
 * <p>It reads {@code available}, decides in Java, then writes the number it computed:
 * <pre>
 *   SELECT available FROM slot WHERE id = ?      -- request A reads 1, request B reads 1
 *   if (available > 0) ...                       -- both decide "a seat is free"
 *   UPDATE slot SET available = 0 WHERE id = ?   -- both write 0 (B waits for A's row lock,
 *                                                --   then overwrites with the same 0)
 *   INSERT INTO slot_hold ...                    -- both insert a hold: 2 holds, 1 seat
 * </pre>
 * Note that it IS inside a transaction. A transaction at Postgres' default isolation (READ
 * COMMITTED) does not stop this: each statement sees committed data, but nothing makes B's
 * earlier read invalid when A commits. "I used @Transactional" is not a fix.
 */
public class NaiveReadThenWriteHoldStrategy implements HoldStrategy {

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final Clock clock;
    private final Duration holdTtl;
    private final ApplicationEventPublisher events;

    public NaiveReadThenWriteHoldStrategy(JdbcClient jdbc, TransactionTemplate tx, Clock clock, Duration holdTtl,
                                          ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.clock = clock;
        this.holdTtl = holdTtl;
        this.events = events;
    }

    @Override
    public HoldResult hold(UUID slotId, UUID reservationId) {
        return hold(slotId, reservationId, () -> { });
    }

    /**
     * @param betweenReadAndWrite runs after the read and before the write. Production passes a
     *        no-op. The Redis lock experiment uses it to simulate the lock holder being paused
     *        (a long GC pause, a slow network call) in the middle of its critical section.
     */
    HoldResult hold(UUID slotId, UUID reservationId, Runnable betweenReadAndWrite) {
        return tx.execute(status -> {
            Optional<Integer> available = jdbc.sql("SELECT available FROM slot WHERE id = :slotId")
                    .param("slotId", slotId)
                    .query(Integer.class)
                    .optional();
            if (available.isEmpty()) {
                return HoldResult.SLOT_NOT_FOUND;
            }
            if (available.get() <= 0) {
                return HoldResult.NO_SLOT;
            }

            betweenReadAndWrite.run();

            // BUG: writes a value computed from a read that may already be stale.
            jdbc.sql("UPDATE slot SET available = :available, version = version + 1 WHERE id = :slotId")
                    .param("available", available.get() - 1)
                    .param("slotId", slotId)
                    .update();
            jdbc.sql("""
                            INSERT INTO slot_hold (reservation_id, slot_id, status, expires_at)
                            VALUES (:reservationId, :slotId, 'HELD', :expiresAt)
                            """)
                    .param("reservationId", reservationId)
                    .param("slotId", slotId)
                    .param("expiresAt", Instant.now(clock).plus(holdTtl).atOffset(ZoneOffset.UTC))
                    .update();
            events.publishEvent(new SlotSeatsChanged(slotId, -1));
            return HoldResult.HELD;
        });
    }
}
