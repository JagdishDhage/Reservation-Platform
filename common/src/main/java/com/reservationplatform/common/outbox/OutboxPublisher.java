package com.reservationplatform.common.outbox;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.transaction.support.TransactionTemplate;

import com.reservationplatform.common.tracing.LogFields;
import com.reservationplatform.common.tracing.TraceContext;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

/**
 * Moves committed events from the {@code outbox} table to Kafka (Redpanda).
 *
 * <p>One batch, in one database transaction:
 * <ol>
 *   <li>{@code SELECT ... WHERE published_at IS NULL ... FOR UPDATE SKIP LOCKED}: lock up to
 *       {@code batchSize} unsent rows. SKIP LOCKED means a second publisher instance (another
 *       replica) skips rows this one has locked instead of waiting or sending them twice.</li>
 *   <li>Send them all to Kafka, keyed by aggregateId (the reservationId), so one reservation's
 *       events stay on one partition, in order.</li>
 *   <li>Wait for the broker's acknowledgement of each, in order. Only then set
 *       {@code published_at}. On the first failure, stop: later rows wait for the next run, so an
 *       event never overtakes an earlier one that failed.</li>
 * </ol>
 *
 * <p>Guarantee: at least once. If the process dies after Kafka acknowledged but before the
 * transaction commits, the rows are still unpublished and get sent again next time. Consumers
 * deduplicate on eventId ({@code processed_message}), so a duplicate has no extra effect.
 *
 * <p>Tracing (Phase 6): each row's stored traceparent becomes the parent of the send, so the Kafka
 * record carries the trace of the request or event that wrote the row, not a new one.
 */
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final KafkaTemplate<String, String> kafka;
    private final int batchSize;
    private final Duration sendTimeout;
    private final Runnable afterBrokerAck;
    private final TraceContext traces;
    private final Timer publishLag;
    private final Counter published;
    private final Counter failures;

    /**
     * @param afterBrokerAck runs after the broker acknowledged a row and before it is marked
     *        published. A no-op in the services; tests make it throw to simulate a crash there.
     */
    public OutboxPublisher(JdbcClient jdbc, TransactionTemplate tx, KafkaTemplate<String, String> kafka,
                           MeterRegistry meters, int batchSize, Duration sendTimeout, Runnable afterBrokerAck) {
        this(jdbc, tx, kafka, meters, batchSize, sendTimeout, afterBrokerAck, TraceContext.none());
    }

    public OutboxPublisher(JdbcClient jdbc, TransactionTemplate tx, KafkaTemplate<String, String> kafka,
                           MeterRegistry meters, int batchSize, Duration sendTimeout, Runnable afterBrokerAck,
                           TraceContext traces) {
        this.traces = traces;
        this.jdbc = jdbc;
        this.tx = tx;
        this.kafka = kafka;
        this.batchSize = batchSize;
        this.sendTimeout = sendTimeout;
        this.afterBrokerAck = afterBrokerAck;
        // Lag = time from "business change committed" to "broker has the event". If this grows,
        // the publisher is falling behind or Kafka is down; that is the alert for Phase 6.
        this.publishLag = Timer.builder("outbox.publish.lag")
                .description("Time from outbox insert to broker acknowledgement")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meters);
        this.published = Counter.builder("outbox.published").register(meters);
        this.failures = Counter.builder("outbox.publish.failures").register(meters);
        Gauge.builder("outbox.pending", this, OutboxPublisher::countPending)
                .description("Events committed but not yet acknowledged by the broker")
                .register(meters);
    }

    private record PendingRow(UUID id, UUID aggregateId, String topic, String envelope, Instant createdAt,
                              String traceparent) {
    }

    /** Publishes one batch. Returns how many rows were sent AND marked published. */
    public int publishPendingBatch() {
        Integer count = tx.execute(status -> {
            List<PendingRow> rows = jdbc.sql("""
                            SELECT id, aggregate_id, topic, envelope::text AS envelope, created_at,
                                   envelope->>'traceparent' AS traceparent
                            FROM outbox
                            WHERE published_at IS NULL
                            ORDER BY seq
                            LIMIT :batchSize
                            FOR UPDATE SKIP LOCKED
                            """)
                    .param("batchSize", batchSize)
                    .query((rs, rowNum) -> new PendingRow(
                            rs.getObject("id", UUID.class),
                            rs.getObject("aggregate_id", UUID.class),
                            rs.getString("topic"),
                            rs.getString("envelope"),
                            rs.getObject("created_at", OffsetDateTime.class).toInstant(),
                            rs.getString("traceparent")))
                    .list();
            if (rows.isEmpty()) {
                return 0;
            }

            // Send the whole batch first (the producer pipelines them), then wait for acks in order.
            List<CompletableFuture<SendResult<String, String>>> sends = new ArrayList<>(rows.size());
            for (PendingRow row : rows) {
                try (var ignored = LogFields.reservation(row.aggregateId())) {
                    sends.add(traces.callAsChildOf(row.traceparent(), "outbox publish",
                            () -> kafka.send(row.topic(), row.aggregateId().toString(), row.envelope())));
                }
            }

            int markedPublished = 0;
            for (int i = 0; i < rows.size(); i++) {
                PendingRow row = rows.get(i);
                try {
                    sends.get(i).get(sendTimeout.toMillis(), TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    recordFailure(row, e);
                    break;
                } catch (ExecutionException | TimeoutException e) {
                    recordFailure(row, e);
                    break;
                }
                afterBrokerAck.run();
                jdbc.sql("UPDATE outbox SET published_at = now() WHERE id = :id")
                        .param("id", row.id())
                        .update();
                publishLag.record(Duration.between(row.createdAt(), Instant.now()));
                published.increment();
                markedPublished++;
            }
            return markedPublished;
        });
        return count == null ? 0 : count;
    }

    private void recordFailure(PendingRow row, Exception e) {
        failures.increment();
        log.warn("Outbox publish failed for event {} on {}; will retry next run", row.id(), row.topic(), e);
        jdbc.sql("UPDATE outbox SET attempts = attempts + 1, last_error = :error WHERE id = :id")
                .param("error", String.valueOf(e.getMessage()))
                .param("id", row.id())
                .update();
    }

    private double countPending() {
        return jdbc.sql("SELECT count(*) FROM outbox WHERE published_at IS NULL").query(Long.class).single();
    }
}
