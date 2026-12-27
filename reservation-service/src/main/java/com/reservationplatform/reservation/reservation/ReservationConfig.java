package com.reservationplatform.reservation.reservation;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.outbox.OutboxWriter;
import com.reservationplatform.reservation.availability.SlotAvailability;
import com.reservationplatform.reservation.idempotency.IdempotencyGuard;

import io.micrometer.core.instrument.MeterRegistry;
import tools.jackson.databind.json.JsonMapper;

/**
 * Builds both reservation creators and picks the active one by flag, like the hold strategies in
 * inventory. Both always exist so tests and demos can compare them in one application.
 */
@Configuration
public class ReservationConfig {

    private static final Logger log = LoggerFactory.getLogger(ReservationConfig.class);

    @Bean
    ReservationStatusMetrics reservationStatusMetrics(JdbcClient jdbc, MeterRegistry meters) {
        return new ReservationStatusMetrics(jdbc, meters);
    }

    @Bean
    OutboxReservationCreator outboxReservationCreator(ReservationRepository reservations, OutboxWriter outbox,
                                                      TransactionTemplate tx) {
        return new OutboxReservationCreator(reservations, outbox, tx);
    }

    /**
     * {@code demo.failpoint.dual-write-crash-rate}: fraction (0.0 to 1.0) of requests that
     * "crash" between the database commit and the Kafka send. Only meaningful in naive mode.
     */
    @Bean
    NaiveDualWriteReservationCreator naiveDualWriteReservationCreator(
            ReservationRepository reservations, TransactionTemplate tx, KafkaTemplate<String, String> kafka,
            EventEnvelopeCodec codec, @Value("${demo.failpoint.dual-write-crash-rate:0.0}") double crashRate) {
        Runnable failpoint = () -> {
            if (crashRate > 0 && ThreadLocalRandom.current().nextDouble() < crashRate) {
                throw new SimulatedCrashException("after commit, before Kafka send");
            }
        };
        return new NaiveDualWriteReservationCreator(reservations, tx, kafka, codec, failpoint);
    }

    @Bean
    @Primary
    ReservationCreator activeReservationCreator(@Value("${demo.naive.dual-write:false}") boolean naive,
                                                OutboxReservationCreator outbox,
                                                NaiveDualWriteReservationCreator dualWrite) {
        if (naive) {
            log.warn("DEMO MODE: naive dual write is active. Events WILL be lost if the process dies mid-request.");
            return dualWrite;
        }
        return outbox;
    }

    @Bean
    IdempotencyGuard idempotencyGuard(StringRedisTemplate redis, ReservationRepository reservations,
                                      @Value("${idempotency.in-progress-ttl:30s}") Duration inProgressTtl,
                                      @Value("${idempotency.response-ttl:24h}") Duration responseTtl,
                                      @Value("${idempotency.max-wait-for-in-flight:5s}") Duration maxWait) {
        return new IdempotencyGuard(redis, reservations, JsonMapper.builder().build(), inProgressTtl, responseTtl,
                maxWait);
    }

    @Bean
    ReservationService reservationService(ReservationCreator creator, IdempotencyGuard idempotency,
                                          ReservationRepository reservations, SlotAvailability availability,
                                          @Value("${demo.naive.double-submit:false}") boolean naiveDoubleSubmit) {
        if (naiveDoubleSubmit) {
            log.warn("DEMO MODE: naive double submit is active. Retried requests WILL create duplicate reservations.");
        }
        return new ReservationService(creator, idempotency, reservations, availability);
    }
}
