package com.reservationplatform.inventory.slot;

import java.util.Optional;
import java.util.UUID;

import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * SQL for creating, reading and releasing slots. The hold SQL lives in the hold strategies,
 * because the difference between those strategies IS their SQL.
 */
@Repository
public class SlotRepository {

    private final JdbcClient jdbc;
    private final ApplicationEventPublisher events;

    public SlotRepository(JdbcClient jdbc, ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        this.events = events;
    }

    public void insert(UUID id, int capacity) {
        jdbc.sql("INSERT INTO slot (id, capacity, available) VALUES (:id, :capacity, :capacity)")
                .param("id", id)
                .param("capacity", capacity)
                .update();
    }

    public Optional<SlotView> findById(UUID id) {
        return jdbc.sql("""
                        SELECT s.id, s.capacity, s.available,
                               (SELECT count(*) FROM slot_hold h
                                WHERE h.slot_id = s.id AND h.status IN ('HELD', 'CONFIRMED')) AS active_holds
                        FROM slot s
                        WHERE s.id = :id
                        """)
                .param("id", id)
                .query((rs, rowNum) -> new SlotView(
                        rs.getObject("id", UUID.class),
                        rs.getInt("capacity"),
                        rs.getInt("available"),
                        rs.getInt("active_holds")))
                .optional();
    }

    public boolean exists(UUID id) {
        return jdbc.sql("SELECT EXISTS (SELECT 1 FROM slot WHERE id = :id)")
                .param("id", id)
                .query(Boolean.class)
                .single();
    }

    /**
     * Marks the hold RELEASED, but only if it is currently HELD. Returns rows affected (0 or 1).
     * The {@code status = 'HELD'} condition makes a second release of the same hold a no-op,
     * so a retried release can never give back a seat twice.
     */
    public int markHoldReleased(UUID slotId, UUID reservationId) {
        return jdbc.sql("""
                        UPDATE slot_hold SET status = 'RELEASED'
                        WHERE reservation_id = :reservationId AND slot_id = :slotId AND status = 'HELD'
                        """)
                .param("reservationId", reservationId)
                .param("slotId", slotId)
                .update();
    }

    /**
     * The reservation was paid: its hold becomes permanent, so the expiry job can no longer
     * release it. Returns rows affected: 0 means the hold was not HELD any more (already
     * confirmed, or already released by expiry; see ReservationConfirmedHandler).
     */
    public int confirmHold(UUID reservationId) {
        return jdbc.sql("UPDATE slot_hold SET status = 'CONFIRMED' WHERE reservation_id = :reservationId AND status = 'HELD'")
                .param("reservationId", reservationId)
                .update();
    }

    /** Gives one seat back. Relative update (available + 1), never an absolute value from Java. */
    public void incrementAvailable(UUID slotId) {
        jdbc.sql("UPDATE slot SET available = available + 1, version = version + 1 WHERE id = :slotId")
                .param("slotId", slotId)
                .update();
        events.publishEvent(new SlotSeatsChanged(slotId, +1));
    }
}
