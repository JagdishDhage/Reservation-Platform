package com.reservationplatform.common.deadletter;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * Gauge {@code messaging.dlq.depth{topic}}: how many records a DLQ topic holds (the sum of its
 * partitions' end offsets). Nobody consumes a DLQ and replay does not delete, so this only grows;
 * an alert fires when it changes. Read from the broker at most every 10 s, so a metrics scrape
 * never waits on Kafka for long.
 */
public class DeadLetterMetrics implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterMetrics.class);
    private static final long REFRESH_NANOS = Duration.ofSeconds(10).toNanos();

    private final Admin admin;
    private final Map<String, Cached> cache = new ConcurrentHashMap<>();

    public DeadLetterMetrics(Admin admin, MeterRegistry meters, List<String> dlqTopics) {
        this.admin = admin;
        for (String topic : dlqTopics) {
            Gauge.builder("messaging.dlq.depth", () -> depth(topic))
                    .description("Records parked in the DLQ topic (replay does not remove them)")
                    .tag("topic", topic)
                    .register(meters);
        }
    }

    /** Last known depth; refreshed from the broker if older than 10 s. -1 if never read. */
    public long depth(String topic) {
        Cached cached = cache.get(topic);
        if (cached == null || System.nanoTime() - cached.readAt > REFRESH_NANOS) {
            try {
                cached = new Cached(readDepth(topic), System.nanoTime());
                cache.put(topic, cached);
            } catch (Exception e) {
                log.debug("Could not read depth of {}: {}", topic, e.toString());
                return cached == null ? -1 : cached.depth;
            }
        }
        return cached.depth;
    }

    private long readDepth(String topic) throws Exception {
        TopicDescription description = admin.describeTopics(List.of(topic)).allTopicNames().get(2, TimeUnit.SECONDS)
                .get(topic);
        Map<TopicPartition, OffsetSpec> latest = description.partitions().stream()
                .collect(Collectors.toMap(p -> new TopicPartition(topic, p.partition()), p -> OffsetSpec.latest()));
        return admin.listOffsets(latest).all().get(2, TimeUnit.SECONDS).values().stream()
                .mapToLong(info -> info.offset()).sum();
    }

    @Override
    public void close() {
        admin.close(Duration.ofSeconds(2));
    }

    private record Cached(long depth, long readAt) {
    }
}
