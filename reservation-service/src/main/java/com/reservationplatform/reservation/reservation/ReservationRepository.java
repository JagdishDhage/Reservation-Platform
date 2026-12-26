package com.reservationplatform.reservation.reservation;

import java.sql.ResultSet;
import java.sql.SQLException;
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

    private static ReservationView map(ResultSet rs, int rowNum) throws SQLException {
        return new ReservationView(
                rs.getObject("id", UUID.class),
                rs.getObject("user_id", UUID.class),
                rs.getObject("slot_id", UUID.class),
                rs.getLong("amount_cents"),
                ReservationStatus.valueOf(rs.getString("status")));
    }
}
