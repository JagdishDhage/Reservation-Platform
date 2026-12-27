package com.reservationplatform.notification.notification;

import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class NotificationRepository {

    private final JdbcClient jdbc;

    public NotificationRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public void recordSent(UUID eventId, UUID reservationId, UUID userId, String type) {
        jdbc.sql("""
                        INSERT INTO notification (id, event_id, reservation_id, user_id, type, status)
                        VALUES (:id, :eventId, :reservationId, :userId, :type, 'SENT')
                        """)
                .param("id", UUID.randomUUID())
                .param("eventId", eventId)
                .param("reservationId", reservationId)
                .param("userId", userId)
                .param("type", type)
                .update();
    }

    public int countFor(UUID reservationId) {
        return jdbc.sql("SELECT count(*) FROM notification WHERE reservation_id = :id")
                .param("id", reservationId)
                .query(Integer.class).single();
    }
}
