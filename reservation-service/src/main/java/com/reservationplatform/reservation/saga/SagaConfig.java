package com.reservationplatform.reservation.saga;

import java.time.Clock;
import java.time.Duration;
import java.util.List;

import org.apache.kafka.clients.admin.Admin;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionTemplate;

import com.reservationplatform.common.deadletter.ConsumerErrorHandlers;
import com.reservationplatform.common.deadletter.DeadLetterMetrics;
import com.reservationplatform.common.deadletter.DeadLetterTopics;
import com.reservationplatform.common.deadletter.RetryPolicy;
import com.reservationplatform.common.deadletter.RetryTopicGate;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.inbox.IdempotentConsumer;
import com.reservationplatform.common.outbox.OutboxWriter;
import com.reservationplatform.reservation.messaging.Topics;
import com.reservationplatform.reservation.reservation.ReservationRepository;

import io.micrometer.core.instrument.MeterRegistry;

@Configuration
public class SagaConfig {

    private static final Logger log = LoggerFactory.getLogger(SagaConfig.class);

    @Bean
    ReservationStateMachine reservationStateMachine() {
        return new ReservationStateMachine();
    }

    @Bean
    Compensation compensation(ReservationRepository reservations, OutboxWriter outbox,
                              @Value("${saga.compensation.initial-backoff:1s}") Duration initialBackoff,
                              @Value("${saga.compensation.multiplier:2}") double multiplier,
                              @Value("${saga.compensation.max-backoff:30s}") Duration maxBackoff,
                              @Value("${saga.compensation.max-attempts:5}") int maxAttempts) {
        return new Compensation(reservations, outbox, initialBackoff, multiplier, maxBackoff, maxAttempts);
    }

    @Bean
    SagaOrchestrator sagaOrchestrator(IdempotentConsumer inbox, ReservationRepository reservations,
                                      ReservationStateMachine machine, Compensation compensation,
                                      OutboxWriter outbox, TransactionTemplate tx, MeterRegistry meters,
                                      @Value("${demo.naive.saga-compensation:false}") boolean naive) {
        if (naive) {
            log.warn("DEMO MODE: naive saga is active. A failed payment will NOT release its seat.");
        }
        return new SagaOrchestrator(inbox, reservations, machine, compensation, outbox, tx, meters, naive);
    }

    @Bean
    SagaEventsListener sagaEventsListener(EventEnvelopeCodec codec, SagaOrchestrator orchestrator) {
        return new SagaEventsListener(codec, orchestrator, new RetryTopicGate(SagaEventsListener.GROUP, Clock.systemUTC()));
    }

    // ---- Phase 5: retry topics and DLQs for the saga's consumer (failure mode 7) ----

    @Bean
    DefaultErrorHandler consumerErrorHandler(KafkaTemplate<String, String> kafka, MeterRegistry meters,
                                             @Value("${messaging.retry.max-attempts:4}") int maxAttempts,
                                             @Value("${messaging.retry.initial-backoff:1s}") Duration initialBackoff,
                                             @Value("${messaging.retry.max-backoff:30s}") Duration maxBackoff,
                                             @Value("${demo.naive.poison-message:false}") boolean naive) {
        return ConsumerErrorHandlers.forConsumerGroup(naive, kafka, SagaEventsListener.GROUP,
                new RetryPolicy(maxAttempts, initialBackoff, 2.0, maxBackoff), meters);
    }

    /** reservation.events.dlq already exists (Phase 3 parks given-up compensations there). */
    @Bean
    KafkaAdmin.NewTopics deadLetterTopics() {
        return DeadLetterTopics.companionsOf(3, Topics.INVENTORY_EVENTS, Topics.PAYMENT_EVENTS);
    }

    @Bean(destroyMethod = "close")
    DeadLetterMetrics deadLetterMetrics(KafkaAdmin kafkaAdmin, MeterRegistry meters) {
        return new DeadLetterMetrics(Admin.create(kafkaAdmin.getConfigurationProperties()), meters, List.of(
                DeadLetterTopics.dlq(Topics.INVENTORY_EVENTS), DeadLetterTopics.dlq(Topics.PAYMENT_EVENTS),
                Topics.RESERVATION_EVENTS_DLQ));
    }

    @Bean
    CompensationRetrier compensationRetrier(ReservationRepository reservations, Compensation compensation,
                                            SagaOrchestrator orchestrator, TransactionTemplate tx,
                                            @Value("${saga.compensation.batch-size:100}") int batchSize,
                                            MeterRegistry meters) {
        return new CompensationRetrier(reservations, compensation, orchestrator, tx, batchSize, meters);
    }

    /** Separate bean so tests can switch the timer off and run the retrier by hand. */
    @Bean
    @ConditionalOnProperty(name = "saga.compensation.scheduling-enabled", havingValue = "true", matchIfMissing = true)
    CompensationRetryScheduler compensationRetryScheduler(CompensationRetrier retrier) {
        return new CompensationRetryScheduler(retrier);
    }

    public static class CompensationRetryScheduler {

        private static final Logger log = LoggerFactory.getLogger(CompensationRetryScheduler.class);

        private final CompensationRetrier retrier;

        CompensationRetryScheduler(CompensationRetrier retrier) {
            this.retrier = retrier;
        }

        @Scheduled(fixedDelayString = "${saga.compensation.poll-interval:500ms}")
        public void run() {
            try {
                retrier.retryDueBatch();
            } catch (RuntimeException e) {
                // Never let one failed run stop the timer; the rows are still due next time.
                log.error("Compensation retry run failed", e);
            }
        }
    }
}
