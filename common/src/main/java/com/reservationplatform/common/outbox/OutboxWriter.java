package com.reservationplatform.common.outbox;

import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.tracing.TraceContext;

/**
 * Writes an event into the {@code outbox} table, inside the caller's business transaction.
 *
 * <p>This is the whole trick of the transactional outbox (CLAUDE.md rule 2, no dual writes):
 * the business row and the event row are written in ONE local database transaction. Either both
 * commit or neither does. Nothing talks to Kafka here; {@link OutboxPublisher} does that later.
 */
public class OutboxWriter {

    /** Every event in this project starts at schema version 1. */
    private static final int SCHEMA_VERSION = 1;

    private final JdbcClient jdbc;
    private final EventEnvelopeCodec codec;
    private final TraceContext traces;

    public OutboxWriter(JdbcClient jdbc, EventEnvelopeCodec codec) {
        this(jdbc, codec, TraceContext.none());
    }

    public OutboxWriter(JdbcClient jdbc, EventEnvelopeCodec codec, TraceContext traces) {
        this.jdbc = jdbc;
        this.codec = codec;
        this.traces = traces;
    }

    /**
     * Builds a new envelope around {@code payload} (fresh eventId, now) and writes it. The current
     * span's traceparent goes into the envelope, so the publisher can continue the same trace
     * later (Phase 6).
     */
    public EventEnvelope append(String topic, String type, UUID aggregateId, Object payload) {
        EventEnvelope envelope = EventEnvelope.newEvent(
                type, aggregateId, SCHEMA_VERSION, traces.currentTraceparent(), codec.mapper().valueToTree(payload));
        write(topic, envelope);
        return envelope;
    }

    public void write(String topic, EventEnvelope envelope) {
        // Refuse to run outside a transaction. Without one, the insert would auto-commit on its
        // own, separately from the business change, and we would be back to a dual write.
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException(
                    "OutboxWriter must be called inside the business transaction (event " + envelope.type() + ")");
        }
        jdbc.sql("""
                        INSERT INTO outbox (id, aggregate_id, topic, event_type, envelope)
                        VALUES (:id, :aggregateId, :topic, :eventType, CAST(:envelope AS jsonb))
                        """)
                .param("id", envelope.eventId())
                .param("aggregateId", envelope.aggregateId())
                .param("topic", topic)
                .param("eventType", envelope.type())
                .param("envelope", codec.toJson(envelope))
                .update();
    }
}
