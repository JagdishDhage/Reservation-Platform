package com.reservationplatform.inventory.messaging;

import java.time.Clock;
import java.time.Duration;
import java.util.List;

import org.apache.kafka.clients.admin.Admin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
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
import com.reservationplatform.common.outbox.OutboxWriter;
import com.reservationplatform.inventory.guard.GuardedHoldStrategy;
import com.reservationplatform.inventory.slot.SlotRepository;

import io.micrometer.core.instrument.MeterRegistry;

@Configuration
public class MessagingConfig {

    private static final Logger log = LoggerFactory.getLogger(MessagingConfig.class);

    @Bean
    ReservationRequestedHandler reservationRequestedHandler(GuardedHoldStrategy hold, OutboxWriter outbox,
                                                            IdempotentConsumer inbox, TransactionTemplate tx,
                                                            EventEnvelopeCodec codec) {
        return new ReservationRequestedHandler(hold, outbox, inbox, tx, codec);
    }

    @Bean
    ReleaseSlotHandler releaseSlotHandler(IdempotentConsumer inbox, SlotRepository slots, OutboxWriter outbox,
                                          EventEnvelopeCodec codec,
                                          @Value("${inventory.chaos.release-fail-rate:0}") double failRate) {
        if (failRate > 0) {
            log.warn("CHAOS: {}% of slot releases will fail (inventory.chaos.release-fail-rate)", failRate * 100);
        }
        return new ReleaseSlotHandler(inbox, slots, outbox, codec, failRate);
    }

    @Bean
    ReservationConfirmedHandler reservationConfirmedHandler(IdempotentConsumer inbox, SlotRepository slots,
                                                            EventEnvelopeCodec codec, MeterRegistry meters) {
        return new ReservationConfirmedHandler(inbox, slots, codec, meters);
    }

    @Bean
    ReservationEventsListener reservationEventsListener(
            EventEnvelopeCodec codec, ReservationRequestedHandler holdHandler, ReleaseSlotHandler releaseHandler,
            ReservationConfirmedHandler confirmHandler, PoisonPill poisonPill,
            @Value("${demo.naive.duplicate-delivery:false}") boolean naive) {
        if (naive) {
            log.warn("DEMO MODE: naive consumer is active. Redelivered events WILL be applied again.");
        }
        return new ReservationEventsListener(codec, holdHandler, releaseHandler, confirmHandler, poisonPill,
                new RetryTopicGate(ReservationEventsListener.GROUP, Clock.systemUTC()), naive);
    }

    @Bean
    PoisonPill poisonPill() {
        return new PoisonPill();
    }

    // ---- Phase 5: what a consumer does when handling throws (failure mode 7) ----

    @Bean
    RetryPolicy retryPolicy(@Value("${messaging.retry.max-attempts:4}") int maxAttempts,
                            @Value("${messaging.retry.initial-backoff:1s}") Duration initialBackoff,
                            @Value("${messaging.retry.max-backoff:30s}") Duration maxBackoff) {
        return new RetryPolicy(maxAttempts, initialBackoff, 2.0, maxBackoff);
    }

    /** Spring Boot puts this one error handler on every listener container of the service. */
    @Bean
    DefaultErrorHandler consumerErrorHandler(KafkaTemplate<String, String> kafka, RetryPolicy policy,
                                             MeterRegistry meters,
                                             @Value("${demo.naive.poison-message:false}") boolean naive) {
        return ConsumerErrorHandlers.forConsumerGroup(naive, kafka, ReservationEventsListener.GROUP, policy, meters);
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
