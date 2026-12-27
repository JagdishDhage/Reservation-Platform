package com.reservationplatform.common.deadletter;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

/** Naming of the companions of a topic: {@code <topic>.retry} and {@code <topic>.dlq} (CLAUDE.md). */
public final class DeadLetterTopics {

    private DeadLetterTopics() {
    }

    public static String retry(String topic) {
        return topic + ".retry";
    }

    public static String dlq(String topic) {
        return topic + ".dlq";
    }

    /** Creates both companions at startup, with the same partition count as the main topic. */
    public static KafkaAdmin.NewTopics companionsOf(int partitions, String... topics) {
        NewTopic[] created = new NewTopic[topics.length * 2];
        for (int i = 0; i < topics.length; i++) {
            created[2 * i] = TopicBuilder.name(retry(topics[i])).partitions(partitions).replicas(1).build();
            created[2 * i + 1] = TopicBuilder.name(dlq(topics[i])).partitions(partitions).replicas(1).build();
        }
        return new KafkaAdmin.NewTopics(created);
    }
}
