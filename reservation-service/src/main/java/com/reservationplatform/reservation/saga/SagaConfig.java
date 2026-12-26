package com.reservationplatform.reservation.saga;

import java.time.Duration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionTemplate;

import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.inbox.IdempotentConsumer;
import com.reservationplatform.common.outbox.OutboxWriter;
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
        return new SagaEventsListener(codec, orchestrator);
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
