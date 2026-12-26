package com.reservationplatform.common;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.redpanda.RedpandaContainer;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.inbox.IdempotentConsumer;
import com.reservationplatform.common.outbox.OutboxPublisher;
import com.reservationplatform.common.outbox.OutboxWriter;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/**
 * Contract tests for the outbox and inbox helpers, on real Postgres 16 and real Redpanda.
 * Wired by hand (no Spring Boot) because common is a library, not an application.
 */
class OutboxAndInboxTest {

    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16-alpine");
    static final RedpandaContainer redpanda = new RedpandaContainer("redpandadata/redpanda:v26.1.22");

    static JdbcClient jdbc;
    static TransactionTemplate tx;
    static KafkaTemplate<String, String> kafka;
    static final EventEnvelopeCodec codec = new EventEnvelopeCodec();

    @BeforeAll
    static void start() {
        postgres.start();
        redpanda.start();
        PGSimpleDataSource dataSource = new PGSimpleDataSource();
        dataSource.setUrl(postgres.getJdbcUrl());
        dataSource.setUser(postgres.getUsername());
        dataSource.setPassword(postgres.getPassword());
        jdbc = JdbcClient.create(dataSource);
        tx = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        // Same DDL as the services' migrations (V1 baseline + outbox publish order).
        jdbc.sql("""
                CREATE TABLE outbox (id UUID PRIMARY KEY, aggregate_id UUID NOT NULL, topic TEXT NOT NULL,
                    event_type TEXT NOT NULL, envelope JSONB NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    published_at TIMESTAMPTZ, attempts INT NOT NULL DEFAULT 0, last_error TEXT,
                    seq BIGINT GENERATED ALWAYS AS IDENTITY);
                CREATE TABLE processed_message (event_id UUID PRIMARY KEY, event_type TEXT NOT NULL,
                    processed_at TIMESTAMPTZ NOT NULL DEFAULT now());
                CREATE TABLE effect (id SERIAL PRIMARY KEY, event_id UUID NOT NULL);
                """).update();
        kafka = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, redpanda.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.ACKS_CONFIG, "all")));
    }

    @AfterAll
    static void stop() {
        redpanda.stop();
        postgres.stop();
    }

    // ---- Outbox --------------------------------------------------------------------------

    @Test
    void writerRefusesToRunOutsideATransaction() {
        OutboxWriter writer = new OutboxWriter(jdbc, codec);

        assertThatThrownBy(() -> writer.append("t", "SlotHeld", UUID.randomUUID(), Map.of()))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void publisherSendsCommittedEventsKeyedByAggregateAndMarksThemPublished() {
        String topic = "test-" + UUID.randomUUID();
        UUID reservationId = UUID.randomUUID();
        List<EventEnvelope> written = tx.execute(status -> List.of(
                new OutboxWriter(jdbc, codec).append(topic, "First", reservationId, Map.of("n", 1)),
                new OutboxWriter(jdbc, codec).append(topic, "Second", reservationId, Map.of("n", 2))));

        int sent = publisher(() -> { }).publishPendingBatch();

        List<ConsumerRecord<String, String>> records = readAll(topic, 2);
        assertThat(sent).isGreaterThanOrEqualTo(2);
        assertThat(records).extracting(ConsumerRecord::key).containsOnly(reservationId.toString());
        assertThat(records).extracting(r -> codec.fromJson(r.value()).eventId())
                .containsExactly(written.get(0).eventId(), written.get(1).eventId());
        assertThat(unpublished(written.get(0).eventId())).isFalse();
    }

    @Test
    void crashAfterBrokerAckBeforeMarkingPublishedResendsTheSameEventId() {
        String topic = "test-" + UUID.randomUUID();
        EventEnvelope event = tx.execute(status ->
                new OutboxWriter(jdbc, codec).append(topic, "SlotHeld", UUID.randomUUID(), Map.of()));

        // Run 1: Kafka acknowledges, then the process "dies" before marking the row published.
        assertThatThrownBy(() -> publisher(() -> {
            throw new SimulatedCrash();
        }).publishPendingBatch()).isInstanceOf(SimulatedCrash.class);
        assertThat(unpublished(event.eventId())).as("rolled back: still pending").isTrue();

        // Run 2, "after restart": the row is sent again and now marked published.
        publisher(() -> { }).publishPendingBatch();

        List<ConsumerRecord<String, String>> records = readAll(topic, 2);
        assertThat(records).as("at least once: the event arrives twice, with the SAME eventId").hasSize(2);
        assertThat(records).extracting(r -> codec.fromJson(r.value()).eventId()).containsOnly(event.eventId());
        assertThat(unpublished(event.eventId())).isFalse();
    }

    // ---- Inbox ---------------------------------------------------------------------------

    @Test
    void sameEventProcessed100TimesHasOneEffect() {
        IdempotentConsumer inbox = new IdempotentConsumer(jdbc, tx);
        UUID eventId = UUID.randomUUID();

        int applied = 0;
        for (int i = 0; i < 100; i++) {
            if (inbox.processOnce(eventId, "SlotHeld", () -> insertEffect(eventId))) {
                applied++;
            }
        }

        assertThat(applied).isEqualTo(1);
        assertThat(effects(eventId)).isEqualTo(1);
    }

    @Test
    void crashDuringTheEffectRollsBackTheMarkerSoTheRedeliveryIsApplied() {
        IdempotentConsumer inbox = new IdempotentConsumer(jdbc, tx);
        UUID eventId = UUID.randomUUID();

        // Delivery 1: the effect is written, then the consumer "dies" before the commit.
        assertThatThrownBy(() -> inbox.processOnce(eventId, "SlotHeld", () -> {
            insertEffect(eventId);
            throw new SimulatedCrash();
        })).isInstanceOf(SimulatedCrash.class);
        assertThat(effects(eventId)).as("rolled back together with the marker").isZero();

        // Delivery 2 (Kafka redelivers because the offset was never committed): applied once.
        assertThat(inbox.processOnce(eventId, "SlotHeld", () -> insertEffect(eventId))).isTrue();
        // Delivery 3 (offset commit lost after the DB commit): skipped.
        assertThat(inbox.processOnce(eventId, "SlotHeld", () -> insertEffect(eventId))).isFalse();
        assertThat(effects(eventId)).isEqualTo(1);
    }

    @Test
    void twentyConcurrentCopiesOfOneEventHaveOneEffect() throws Exception {
        IdempotentConsumer inbox = new IdempotentConsumer(jdbc, tx);
        UUID eventId = UUID.randomUUID();
        AtomicInteger applied = new AtomicInteger();
        CountDownLatch start = new CountDownLatch(1);

        try (ExecutorService pool = Executors.newFixedThreadPool(20)) {
            for (int i = 0; i < 20; i++) {
                pool.submit(() -> {
                    start.await();
                    if (inbox.processOnce(eventId, "SlotHeld", () -> insertEffect(eventId))) {
                        applied.incrementAndGet();
                    }
                    return null;
                });
            }
            start.countDown();
        }

        assertThat(applied.get()).isEqualTo(1);
        assertThat(effects(eventId)).isEqualTo(1);
    }

    // ---- helpers -------------------------------------------------------------------------

    private static OutboxPublisher publisher(Runnable afterBrokerAck) {
        return new OutboxPublisher(jdbc, tx, kafka, new SimpleMeterRegistry(), 100, Duration.ofSeconds(10),
                afterBrokerAck);
    }

    private static boolean unpublished(UUID eventId) {
        return jdbc.sql("SELECT published_at IS NULL FROM outbox WHERE id = :id")
                .param("id", eventId).query(Boolean.class).single();
    }

    private static void insertEffect(UUID eventId) {
        jdbc.sql("INSERT INTO effect (event_id) VALUES (:id)").param("id", eventId).update();
    }

    private static int effects(UUID eventId) {
        return jdbc.sql("SELECT count(*) FROM effect WHERE event_id = :id")
                .param("id", eventId).query(Integer.class).single();
    }

    /** Reads the topic from the start until {@code expected} records arrived or 10 s passed. */
    private static List<ConsumerRecord<String, String>> readAll(String topic, int expected) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, redpanda.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + 10_000;
            while (records.size() < expected && System.currentTimeMillis() < deadline) {
                consumer.poll(Duration.ofMillis(200)).forEach(records::add);
            }
        }
        return records;
    }

    static class SimulatedCrash extends RuntimeException {
    }
}
