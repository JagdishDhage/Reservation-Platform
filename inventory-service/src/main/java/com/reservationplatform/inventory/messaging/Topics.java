package com.reservationplatform.inventory.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Topics inventory reads and writes. Declared here as well as in reservation-service so either
 * service can start first; KafkaAdmin skips topics that already exist.
 */
@Configuration
public class Topics {

    public static final String RESERVATION_EVENTS = "reservation.events";
    public static final String INVENTORY_EVENTS = "inventory.events";

    private static final int PARTITIONS = 3;

    @Bean
    NewTopic reservationEventsTopic() {
        return TopicBuilder.name(RESERVATION_EVENTS).partitions(PARTITIONS).replicas(1).build();
    }

    @Bean
    NewTopic inventoryEventsTopic() {
        return TopicBuilder.name(INVENTORY_EVENTS).partitions(PARTITIONS).replicas(1).build();
    }
}
