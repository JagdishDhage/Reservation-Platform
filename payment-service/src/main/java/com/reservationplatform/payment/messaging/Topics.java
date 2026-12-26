package com.reservationplatform.payment.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Topics payment reads and writes. Declared in every service that uses them so any service can
 * start first; KafkaAdmin skips topics that already exist.
 */
@Configuration
public class Topics {

    public static final String RESERVATION_EVENTS = "reservation.events";
    public static final String PAYMENT_EVENTS = "payment.events";

    private static final int PARTITIONS = 3;

    @Bean
    NewTopic reservationEventsTopic() {
        return TopicBuilder.name(RESERVATION_EVENTS).partitions(PARTITIONS).replicas(1).build();
    }

    @Bean
    NewTopic paymentEventsTopic() {
        return TopicBuilder.name(PAYMENT_EVENTS).partitions(PARTITIONS).replicas(1).build();
    }
}
