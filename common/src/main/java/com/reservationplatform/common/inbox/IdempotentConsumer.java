package com.reservationplatform.common.inbox;

import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The inbox: makes a consumer's effect happen once, even though Kafka delivers at least once
 * (CLAUDE.md rule 3).
 *
 * <p>In ONE transaction: insert the eventId into {@code processed_message}, then run the effect.
 * <ul>
 *   <li>First delivery: the insert succeeds, the effect runs, both commit together.</li>
 *   <li>Redelivery (consumer crashed before committing its Kafka offset, rebalance, outbox
 *       resend): the insert hits the primary key, inserts 0 rows, the effect is skipped.</li>
 *   <li>Crash or exception during the effect: the whole transaction rolls back, including the
 *       processed_message row, so the redelivery is processed normally. Nothing is lost.</li>
 *   <li>Two copies at the same moment: the second insert waits on the first one's primary-key
 *       lock. If the first commits, the second inserts 0 rows and skips.</li>
 * </ul>
 * Why the same transaction matters: if the marker were written separately, a crash between the
 * two writes would either lose the effect (marker written, effect not) or apply it twice
 * (effect written, marker not).
 */
public class IdempotentConsumer {

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;

    public IdempotentConsumer(JdbcClient jdbc, TransactionTemplate tx) {
        this.jdbc = jdbc;
        this.tx = tx;
    }

    /**
     * @return true if the effect ran now; false if this event was already processed.
     */
    public boolean processOnce(UUID eventId, String eventType, Runnable effect) {
        Boolean applied = tx.execute(status -> {
            int inserted = jdbc.sql("""
                            INSERT INTO processed_message (event_id, event_type)
                            VALUES (:eventId, :eventType)
                            ON CONFLICT (event_id) DO NOTHING
                            """)
                    .param("eventId", eventId)
                    .param("eventType", eventType)
                    .update();
            if (inserted == 0) {
                return false;
            }
            effect.run();
            return true;
        });
        return Boolean.TRUE.equals(applied);
    }
}
