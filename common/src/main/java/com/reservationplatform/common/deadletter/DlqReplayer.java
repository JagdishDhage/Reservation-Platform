package com.reservationplatform.common.deadletter;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Re-publishes selected DLQ records to the topic they came from, after the cause was fixed.
 *
 * <p>Why replaying is safe: every consumer is idempotent (inbox on {@code eventId}). A group that
 * already handled the event skips it; the group that failed handles it now. The record keeps its
 * key (so its partition and per-reservation order) and its payload; the dead-letter headers are
 * dropped so the retry count starts again from zero.
 *
 * <p>It reads the DLQ from the start up to the end offsets seen when it starts, without a consumer
 * group and without committing: the DLQ itself is never changed. Running it twice republishes
 * twice, which the inbox makes harmless.
 */
public class DlqReplayer {

    private final String bootstrapServers;
    private final JsonMapper json = JsonMapper.builder().build();

    public DlqReplayer(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    /**
     * Which records to replay. At least one selector must be set, so a typo never replays a
     * whole DLQ by accident.
     *
     * @param eventIds only these event ids (empty = no filter on id)
     * @param failedGroup only records this consumer group gave up on (null = any)
     * @param all replay every record that matches the other filters
     */
    public record Selection(Set<String> eventIds, String failedGroup, boolean all) {

        public Selection {
            if (eventIds.isEmpty() && failedGroup == null && !all) {
                throw new IllegalArgumentException("Choose records: --event-id, --group or --all");
            }
        }

        boolean matches(String eventId, String group) {
            return (eventIds.isEmpty() || eventIds.contains(eventId)) && (failedGroup == null || failedGroup.equals(group));
        }
    }

    /** What happened to one DLQ record. */
    public record Line(int partition, long offset, String eventId, String type, String failedGroup, String attempts,
                       String error, String action) {
    }

    public List<Line> replay(String dlqTopic, Selection selection, boolean dryRun, Consumer<Line> out) {
        List<Line> lines = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProperties());
             KafkaProducer<String, String> producer = dryRun ? null : new KafkaProducer<>(producerProperties())) {
            List<TopicPartition> partitions = consumer.partitionsFor(dlqTopic, Duration.ofSeconds(10)).stream()
                    .map(p -> new TopicPartition(dlqTopic, p.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);

            while (partitions.stream().anyMatch(p -> consumer.position(p) < end.get(p))) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    if (record.offset() >= end.get(new TopicPartition(record.topic(), record.partition()))) {
                        continue; // arrived after we started: not part of this run
                    }
                    Line line = handle(record, selection, dryRun, producer);
                    lines.add(line);
                    out.accept(line);
                }
            }
            if (producer != null) {
                producer.flush();
            }
        }
        return lines;
    }

    private Line handle(ConsumerRecord<String, String> record, Selection selection, boolean dryRun,
                        KafkaProducer<String, String> producer) {
        String eventId = field(record.value(), "eventId");
        String type = field(record.value(), "type");
        String group = DeadLetterHeaders.text(record.headers(), DeadLetterHeaders.FAILED_GROUP);
        String target = DeadLetterHeaders.text(record.headers(), DeadLetterHeaders.ORIGINAL_TOPIC);
        String action;
        if (!selection.matches(eventId, group)) {
            action = "skip (not selected)";
        } else if (target == null) {
            // Phase 3: the saga parks a given-up compensation here itself. Replaying the raw command
            // would bypass the state machine; the saga has its own replay endpoint for that.
            action = "skip (no " + DeadLetterHeaders.ORIGINAL_TOPIC + "; parked by the saga, use POST /reservations/{id}/compensation/replay)";
        } else if (dryRun) {
            action = "would replay to " + target;
        } else {
            ProducerRecord<String, String> replay = new ProducerRecord<>(target, null, record.key(), record.value());
            record.headers().forEach(h -> {
                if (!DeadLetterHeaders.isDeadLetterHeader(h.key())) {
                    replay.headers().add(h.key(), h.value());
                }
            });
            DeadLetterHeaders.put(replay.headers(), DeadLetterHeaders.REPLAYED_FROM,
                    record.topic() + "@" + record.partition() + ":" + record.offset());
            try {
                producer.send(replay).get(10, TimeUnit.SECONDS);
            } catch (Exception e) {
                throw new IllegalStateException("Could not replay " + record.topic() + "@" + record.partition() + ":"
                        + record.offset(), e);
            }
            action = "replayed to " + target;
        }
        return new Line(record.partition(), record.offset(), eventId, type, group,
                DeadLetterHeaders.text(record.headers(), DeadLetterHeaders.ATTEMPTS),
                DeadLetterHeaders.text(record.headers(), DeadLetterHeaders.ERROR_CLASS), action);
    }

    /** A top-level text field of the JSON value, or "?" if the value is not JSON (a poison message may not be). */
    private String field(String value, String name) {
        try {
            JsonNode node = json.readTree(value).get(name);
            return node == null ? "?" : node.asString();
        } catch (Exception e) {
            return "?";
        }
    }

    private Properties consumerProperties() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        return props;
    }

    private Properties producerProperties() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        return props;
    }

    /**
     * Command line: {@code make replay-dlq DLQ=<topic> ARGS="..."}.
     * <pre>
     *   --dlq reservation.events.dlq     the DLQ topic (required)
     *   --event-id &lt;uuid&gt;[,&lt;uuid&gt;...]   only these events
     *   --group inventory-service        only what this consumer group gave up on
     *   --all                            every record (combined with the filters above)
     *   --dry-run                        print what would happen, send nothing
     *   --bootstrap localhost:19092      broker address (default: the compose stack)
     * </pre>
     */
    public static void main(String[] args) {
        String bootstrap = "localhost:19092";
        String dlq = null;
        Set<String> eventIds = Set.of();
        String group = null;
        boolean all = false;
        boolean dryRun = false;
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--bootstrap" -> bootstrap = args[++i];
                case "--dlq" -> dlq = args[++i];
                case "--event-id" -> eventIds = Set.of(args[++i].split(","));
                case "--group" -> group = args[++i];
                case "--all" -> all = true;
                case "--dry-run" -> dryRun = true;
                default -> throw new IllegalArgumentException("Unknown argument: " + args[i]);
            }
        }
        if (dlq == null) {
            throw new IllegalArgumentException("--dlq <topic> is required");
        }
        Selection selection = new Selection(eventIds, group, all);
        System.out.printf("%s %s%s%n", dryRun ? "DRY RUN:" : "REPLAY:", dlq, dryRun ? " (nothing will be sent)" : "");
        System.out.printf("%-4s %-7s %-36s %-22s %-20s %-4s %-40s %s%n", "part", "offset", "eventId", "type",
                "failed group", "try", "error", "action");
        List<Line> lines = new DlqReplayer(bootstrap).replay(dlq, selection, dryRun, line -> System.out.printf(
                "%-4d %-7d %-36s %-22s %-20s %-4s %-40s %s%n", line.partition(), line.offset(), line.eventId(),
                line.type(), line.failedGroup(), line.attempts(), shortName(line.error()), line.action()));
        Map<String, Long> summary = lines.stream().collect(Collectors.groupingBy(
                l -> l.action().startsWith("skip") ? "skipped"
                        : l.action().startsWith("would") ? "would replay" : "replayed", Collectors.counting()));
        System.out.printf("%d record(s) read: %s%n", lines.size(), summary);
    }

    private static String shortName(String className) {
        return className == null ? "-" : className.substring(className.lastIndexOf('.') + 1);
    }
}
