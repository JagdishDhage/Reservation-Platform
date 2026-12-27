package com.reservationplatform.payment.messaging;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.micrometer.tracing.test.autoconfigure.AutoConfigureTracing;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.redpanda.RedpandaContainer;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.payment.PaymentTestcontainers;

/**
 * Phase 6, failure mode 9: one trace id survives a Kafka hop AND the outbox. A PaymentRequested
 * arrives with a {@code traceparent} header; payment-service handles it, writes PaymentSucceeded to
 * its outbox, and the outbox publisher sends it later, on another thread. The answer on
 * payment.events must still be in the same trace: in its Kafka header and in its envelope.
 *
 * <p>Without the outbox carrying the traceparent, the publisher would send with no active span and
 * the answer would start a brand-new trace: the saga would fall apart into one trace per hop.
 */
// Turns tracing on (Spring Boot turns it off in tests). Note: management.tracing.export.enabled=false
// would stop spans being created at all, not only exported, so it is not set here; with no
// collector running, the exporter's failed sends are logged and ignored.
@AutoConfigureTracing
@SpringBootTest
@Import(PaymentTestcontainers.class)
class TracePropagationTest {

    private static final String TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";
    private static final String CALLER = "00-" + TRACE_ID + "-00f067aa0ba902b7-01";

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    EventEnvelopeCodec codec;

    @Autowired
    RedpandaContainer redpanda;

    @Test
    void theAnswerLeavesThroughTheOutboxInTheSameTrace() {
        UUID reservationId = UUID.randomUUID();
        EventEnvelope request = EventEnvelope.newEvent(Events.PAYMENT_REQUESTED, reservationId, 1, CALLER,
                codec.mapper().valueToTree(new Events.PaymentRequested(reservationId, 2500)));
        ProducerRecord<String, String> record = new ProducerRecord<>(Topics.RESERVATION_EVENTS,
                reservationId.toString(), codec.toJson(request));
        record.headers().add("traceparent", CALLER.getBytes(StandardCharsets.UTF_8));
        // The raw producer, not KafkaTemplate.send: the template is observed and would add a
        // traceparent of its own. The header above must be the only trace context the service gets.
        kafka.execute(producer -> {
            try {
                return producer.send(record).get();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });

        ConsumerRecord<String, String> answer = answerFor(reservationId);

        String headerTraceparent = new String(lastHeader(answer, "traceparent"), StandardCharsets.UTF_8);
        String envelopeTraceparent = codec.fromJson(answer.value()).traceparent();
        assertThat(traceId(headerTraceparent)).as("Kafka header").isEqualTo(TRACE_ID);
        assertThat(traceId(envelopeTraceparent)).as("envelope (stored in the outbox row)").isEqualTo(TRACE_ID);
        // New spans of the same trace, not a copy of the caller's span.
        assertThat(headerTraceparent).isNotEqualTo(CALLER);
    }

    private ConsumerRecord<String, String> answerFor(UUID reservationId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, redpanda.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "test-reader-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(Topics.PAYMENT_EVENTS));
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> candidate : consumer.poll(Duration.ofMillis(200))) {
                    if (reservationId.toString().equals(candidate.key())) {
                        return candidate;
                    }
                }
            }
        }
        throw new AssertionError("no answer on " + Topics.PAYMENT_EVENTS + " for " + reservationId);
    }

    private static byte[] lastHeader(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        assertThat(header).as("header " + name).isNotNull();
        return header.value();
    }

    private static String traceId(String traceparent) {
        assertThat(traceparent).isNotNull();
        return traceparent.split("-")[1];
    }
}
