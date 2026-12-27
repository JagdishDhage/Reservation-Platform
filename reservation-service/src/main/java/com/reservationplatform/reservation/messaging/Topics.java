package com.reservationplatform.reservation.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Topic names, and the topics this service publishes to or consumes from.
 *
 * <p>Declared as beans so Spring's KafkaAdmin creates them at startup if they are missing.
 * A topic used by two services is declared in both; KafkaAdmin skips topics that already exist,
 * so either service can start first.
 */
@Configuration
public class Topics {

    public static final String RESERVATION_EVENTS = "reservation.events";
    public static final String INVENTORY_EVENTS = "inventory.events";
    public static final String PAYMENT_EVENTS = "payment.events";
    /**
     * Where a compensation that gave up is parked for a human (Phase 3). Since Phase 5, inventory
     * and payment also park poison messages from reservation.events here (common/deadletter);
     * those carry an x-original-topic header, the saga's records do not.
     */
    public static final String RESERVATION_EVENTS_DLQ = "reservation.events.dlq";

    /** 3 partitions: room for 3 consumer instances. Records are keyed by reservationId. */
    private static final int PARTITIONS = 3;

    @Bean
    NewTopic reservationEventsTopic() {
        return TopicBuilder.name(RESERVATION_EVENTS).partitions(PARTITIONS).replicas(1).build();
    }

    @Bean
    NewTopic inventoryEventsTopic() {
        return TopicBuilder.name(INVENTORY_EVENTS).partitions(PARTITIONS).replicas(1).build();
    }

    @Bean
    NewTopic paymentEventsTopic() {
        return TopicBuilder.name(PAYMENT_EVENTS).partitions(PARTITIONS).replicas(1).build();
    }

    @Bean
    NewTopic reservationEventsDlqTopic() {
        return TopicBuilder.name(RESERVATION_EVENTS_DLQ).partitions(PARTITIONS).replicas(1).build();
    }
}
