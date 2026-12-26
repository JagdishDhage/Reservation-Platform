package com.reservationplatform.reservation.reservation;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class ReservationRepository {

    private static final String COLUMNS = "id, user_id, slot_id, amount_cents, status";

    private final JdbcClient jdbc;

    public ReservationRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Throws DuplicateKeyException if the idempotency key was already used. */
    public void insertPending(UUID id, NewReservation reservation) {
        jdbc.sql("""
                        INSERT INTO reservation (id, user_id, slot_id, amount_cents, status, idempotency_key)
                        VALUES (:id, :userId, :slotId, :amountCents, 'PENDING', :idempotencyKey)
                        """)
                .param("id", id)
                .param("userId", reservation.userId())
                .param("slotId", reservation.slotId())
                .param("amountCents", reservation.amountCents())
                .param("idempotencyKey", reservation.idempotencyKey())
                .update();
    }

    public Optional<ReservationView> findById(UUID id) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM reservation WHERE id = :id")
                .param("id", id)
                .query(ReservationRepository::map)
                .optional();
    }

    public Optional<ReservationView> findByIdempotencyKey(String key) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM reservation WHERE idempotency_key = :key")
                .param("key", key)
                .query(ReservationRepository::map)
                .optional();
    }

    /**
     * Moves a reservation from {@code from} to {@code to}, but only if it is still in
     * {@code from}. Returns rows affected. 0 means it was already moved (duplicate or late event),
     * so an out-of-order or repeated event can never drag the state machine backwards.
     */
    public int transition(UUID id, ReservationStatus from, ReservationStatus to) {
        return jdbc.sql("""
                        UPDATE reservation
                        SET status = :to, version = version + 1, updated_at = now()
                        WHERE id = :id AND status = :from
                        """)
                .param("id", id)
                .param("from", from.name())
                .param("to", to.name())
                .update();
    }

    /**
     * Reads the reservation and locks its row until the transaction ends. The saga decides the next
     * status from what it reads here, so nobody else (another consumer thread, the compensation
     * retrier) may change the row between that read and the write.
     */
    public Optional<ReservationView> lockById(UUID id) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM reservation WHERE id = :id FOR UPDATE")
                .param("id", id)
                .query(ReservationRepository::map)
                .optional();
    }

    /** Records that ReleaseSlot was sent for the given attempt, and when to send it again. */
    public void scheduleCompensation(UUID id, int attempts, Duration retryAfter) {
        jdbc.sql("""
                        UPDATE reservation
                        SET compensation_attempts = :attempts,
                            next_compensation_at = now() + make_interval(secs => :seconds)
                        WHERE id = :id
                        """)
                .param("id", id)
                .param("attempts", attempts)
                .param("seconds", retryAfter.toMillis() / 1000.0)
                .update();
    }

    /** Nothing more to retry: the seat came back, or compensation gave up. */
    public void stopCompensation(UUID id) {
        jdbc.sql("UPDATE reservation SET next_compensation_at = NULL WHERE id = :id")
                .param("id", id)
                .update();
    }

    public int compensationAttempts(UUID id) {
        return jdbc.sql("SELECT compensation_attempts FROM reservation WHERE id = :id")
                .param("id", id)
                .query(Integer.class)
                .single();
    }

    /**
     * PAYMENT_FAILED reservations whose retry time has come, locked. {@code SKIP LOCKED}: two
     * service instances split the work instead of both retrying the same reservation, and a row
     * the saga consumer is updating right now is simply picked up next time.
     */
    public List<DueCompensation> lockDueCompensations(int limit) {
        return jdbc.sql("""
                        SELECT id, slot_id, compensation_attempts FROM reservation
                        WHERE status = 'PAYMENT_FAILED' AND next_compensation_at <= now()
                        ORDER BY next_compensation_at
                        LIMIT :limit
                        FOR UPDATE SKIP LOCKED
                        """)
                .param("limit", limit)
                .query((rs, rowNum) -> new DueCompensation(rs.getObject("id", UUID.class),
                        rs.getObject("slot_id", UUID.class), rs.getInt("compensation_attempts")))
                .list();
    }

    public record DueCompensation(UUID reservationId, UUID slotId, int attempts) {
    }

    private static ReservationView map(ResultSet rs, int rowNum) throws SQLException {
        return new ReservationView(
                rs.getObject("id", UUID.class),
                rs.getObject("user_id", UUID.class),
                rs.getObject("slot_id", UUID.class),
                rs.getLong("amount_cents"),
                ReservationStatus.valueOf(rs.getString("status")));
    }
}
