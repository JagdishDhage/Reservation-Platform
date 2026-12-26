package com.reservationplatform.reservation;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.function.Predicate;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;

/**
 * Reads a topic from the very beginning with a throwaway consumer group, and returns the events
 * matching a filter. Used to answer "did this event reach the broker, and how many times?".
 */
public final class TopicReader {

    private static final EventEnvelopeCodec CODEC = new EventEnvelopeCodec();

    private TopicReader() {
    }

    /**
     * Polls until {@code expected} matching events were seen or {@code maxWait} passed. To prove
     * an event is ABSENT, pass a large expected count and a short wait: everything that exists is
     * read within the wait.
     */
    public static List<EventEnvelope> read(String bootstrapServers, String topic, Predicate<EventEnvelope> filter,
                                           int expected, Duration maxWait) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "test-reader-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        List<EventEnvelope> matches = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + maxWait.toNanos();
            while (matches.size() < expected && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(200)).forEach(record -> {
                    EventEnvelope event = CODEC.fromJson(record.value());
                    if (filter.test(event)) {
                        matches.add(event);
                    }
                });
            }
        }
        return matches;
    }
}
