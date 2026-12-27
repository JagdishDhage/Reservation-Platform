package com.reservationplatform.notification.messaging;

import java.time.Clock;
import java.time.Duration;
import java.util.List;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.transaction.support.TransactionTemplate;

import com.reservationplatform.common.deadletter.ConsumerErrorHandlers;
import com.reservationplatform.common.deadletter.DeadLetterMetrics;
import com.reservationplatform.common.deadletter.DeadLetterTopics;
import com.reservationplatform.common.deadletter.RetryPolicy;
import com.reservationplatform.common.deadletter.RetryTopicGate;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.inbox.IdempotentConsumer;
import com.reservationplatform.notification.notification.NotificationRepository;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * Wiring for the notification consumer. It does NOT import common's outbox configuration: this
 * service never publishes, has no outbox table, and an outbox publisher would poll a table that
 * does not exist. It takes only the inbox and the envelope codec.
 */
@Configuration
public class NotificationConfig {

    @Bean
    EventEnvelopeCodec eventEnvelopeCodec() {
        return new EventEnvelopeCodec();
    }

    @Bean
    IdempotentConsumer idempotentConsumer(JdbcClient jdbc, TransactionTemplate tx) {
        return new IdempotentConsumer(jdbc, tx);
    }

    @Bean
    ReservationOutcomeHandler reservationOutcomeHandler(IdempotentConsumer inbox, NotificationRepository notifications,
                                                        EventEnvelopeCodec codec) {
        return new ReservationOutcomeHandler(inbox, notifications, codec);
    }

    @Bean
    ReservationOutcomeListener reservationOutcomeListener(EventEnvelopeCodec codec, ReservationOutcomeHandler handler) {
        return new ReservationOutcomeListener(codec, handler,
                new RetryTopicGate(ReservationOutcomeListener.GROUP, Clock.systemUTC()));
    }

    @Bean
    DefaultErrorHandler consumerErrorHandler(KafkaTemplate<String, String> kafka, MeterRegistry meters,
                                             @Value("${messaging.retry.max-attempts:4}") int maxAttempts,
                                             @Value("${messaging.retry.initial-backoff:1s}") Duration initialBackoff,
                                             @Value("${messaging.retry.max-backoff:30s}") Duration maxBackoff,
                                             @Value("${demo.naive.poison-message:false}") boolean naive) {
        return ConsumerErrorHandlers.forConsumerGroup(naive, kafka, ReservationOutcomeListener.GROUP,
                new RetryPolicy(maxAttempts, initialBackoff, 2.0, maxBackoff), meters);
    }

    @Bean
    NewTopic reservationEventsTopic() {
        return TopicBuilder.name(Topics.RESERVATION_EVENTS).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    @Bean
    KafkaAdmin.NewTopics deadLetterTopics() {
        return DeadLetterTopics.companionsOf(Topics.PARTITIONS, Topics.RESERVATION_EVENTS);
    }

    @Bean(destroyMethod = "close")
    DeadLetterMetrics deadLetterMetrics(KafkaAdmin kafkaAdmin, MeterRegistry meters) {
        return new DeadLetterMetrics(Admin.create(kafkaAdmin.getConfigurationProperties()), meters,
                List.of(DeadLetterTopics.dlq(Topics.RESERVATION_EVENTS)));
    }
}
