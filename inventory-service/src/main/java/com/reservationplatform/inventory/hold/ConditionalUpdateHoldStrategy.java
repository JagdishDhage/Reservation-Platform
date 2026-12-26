package com.reservationplatform.inventory.hold;

import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;

import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

import com.reservationplatform.inventory.slot.SlotSeatsChanged;

/**
 * THE FIX for the last-slot race (failure mode 4).
 *
 * <p>The decision "is there a seat left?" and the write "take it" are ONE SQL statement:
 * <pre>UPDATE slot SET available = available - 1 WHERE id = ? AND available > 0</pre>
 * Postgres locks the row while it runs that statement. If 200 requests arrive at once, they
 * queue on that row lock, and each one re-checks {@code available > 0} against the latest
 * committed value. So exactly {@code capacity} of them see "1 row updated"; everyone after
 * that sees "0 rows updated" and gets NO_SLOT. There is no gap between the check and the
 * write for another request to slip into, and no lock is held in Java code.
 */
public class ConditionalUpdateHoldStrategy implements HoldStrategy {

    /** Postgres SQLSTATE for "foreign key violation". */
    private static final String FOREIGN_KEY_VIOLATION = "23503";

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final Clock clock;
    private final Duration holdTtl;
    private final ApplicationEventPublisher events;

    public ConditionalUpdateHoldStrategy(JdbcClient jdbc, TransactionTemplate tx, Clock clock, Duration holdTtl,
                                         ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.clock = clock;
        this.holdTtl = holdTtl;
        this.events = events;
    }

    @Override
    public HoldResult hold(UUID slotId, UUID reservationId) {
        try {
            return tx.execute(status -> {
                // Step 1: record the hold FIRST. If this reservation already holds a seat, the
                // primary key makes this a no-op (0 rows) and we stop: a retried request must not
                // take a second seat. Doing this first also means a retry after a sold-out slot
                // still answers ALREADY_HELD rather than NO_SLOT.
                int inserted = jdbc.sql("""
                                INSERT INTO slot_hold (reservation_id, slot_id, status, expires_at)
                                VALUES (:reservationId, :slotId, 'HELD', :expiresAt)
                                ON CONFLICT (reservation_id) DO NOTHING
                                """)
                        .param("reservationId", reservationId)
                        .param("slotId", slotId)
                        .param("expiresAt", expiresAt())
                        .update();
                if (inserted == 0) {
                    return HoldResult.ALREADY_HELD;
                }

                // Step 2: check AND take a seat in one atomic statement. Rows affected is the answer.
                int decremented = jdbc.sql("""
                                UPDATE slot
                                SET available = available - 1, version = version + 1
                                WHERE id = :slotId AND available > 0
                                """)
                        .param("slotId", slotId)
                        .update();
                if (decremented == 0) {
                    // Sold out. Roll back so the hold row from step 1 disappears too: the hold and
                    // the seat count always change together or not at all.
                    status.setRollbackOnly();
                    return HoldResult.NO_SLOT;
                }
                events.publishEvent(new SlotSeatsChanged(slotId, -1));
                return HoldResult.HELD;
            });
        } catch (DataIntegrityViolationException e) {
            // slot_hold.slot_id references slot(id): an unknown slot fails the insert in step 1.
            if (isForeignKeyViolation(e)) {
                return HoldResult.SLOT_NOT_FOUND;
            }
            throw e;
        }
    }

    private OffsetDateTime expiresAt() {
        return Instant.now(clock).plus(holdTtl).atOffset(ZoneOffset.UTC);
    }

    private static boolean isForeignKeyViolation(DataIntegrityViolationException e) {
        return e.getMostSpecificCause() instanceof SQLException sql
                && FOREIGN_KEY_VIOLATION.equals(sql.getSQLState());
    }
}
