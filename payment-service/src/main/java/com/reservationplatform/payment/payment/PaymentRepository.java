package com.reservationplatform.payment.payment;

import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class PaymentRepository {

    private final JdbcClient jdbc;

    public PaymentRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<Payment> findByReservationId(UUID reservationId) {
        return jdbc.sql("""
                        SELECT id, reservation_id, status, amount_cents, provider_ref, failure_reason
                        FROM payment WHERE reservation_id = :reservationId
                        """)
                .param("reservationId", reservationId)
                .query((rs, rowNum) -> new Payment(
                        rs.getObject("id", UUID.class),
                        rs.getObject("reservation_id", UUID.class),
                        PaymentStatus.valueOf(rs.getString("status")),
                        rs.getLong("amount_cents"),
                        rs.getString("provider_ref"),
                        rs.getString("failure_reason")))
                .optional();
    }

    /** Throws DuplicateKeyException if this reservation already has a payment. */
    public void insert(Payment payment) {
        jdbc.sql("""
                        INSERT INTO payment (id, reservation_id, status, amount_cents, provider_ref, failure_reason)
                        VALUES (:id, :reservationId, :status, :amountCents, :providerRef, :failureReason)
                        """)
                .param("id", payment.id())
                .param("reservationId", payment.reservationId())
                .param("status", payment.status().name())
                .param("amountCents", payment.amountCents())
                .param("providerRef", payment.providerRef())
                .param("failureReason", payment.failureReason())
                .update();
    }
}
