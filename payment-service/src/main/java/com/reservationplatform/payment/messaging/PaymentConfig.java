package com.reservationplatform.payment.messaging;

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

import com.reservationplatform.common.deadletter.ConsumerErrorHandlers;
import com.reservationplatform.common.deadletter.DeadLetterMetrics;
import com.reservationplatform.common.deadletter.DeadLetterTopics;
import com.reservationplatform.common.deadletter.RetryPolicy;
import com.reservationplatform.common.deadletter.RetryTopicGate;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.inbox.IdempotentConsumer;
import com.reservationplatform.common.outbox.OutboxWriter;
import com.reservationplatform.payment.payment.FakePaymentProvider;
import com.reservationplatform.payment.payment.PaymentRepository;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.observation.ObservationRegistry;

@Configuration
public class PaymentConfig {

    private static final Logger log = LoggerFactory.getLogger(PaymentConfig.class);

    /** Chaos switches come from the env vars FAIL_RATE, LATENCY_MS and FAIL_FIRST_N (see application.yml). */
    @Bean
    FakePaymentProvider fakePaymentProvider(@Value("${payment.provider.fail-rate}") double failRate,
                                            @Value("${payment.provider.latency-ms}") long latencyMs,
                                            @Value("${payment.provider.fail-first-n}") int failFirstN,
                                            ObservationRegistry observations) {
        if (failRate > 0 || latencyMs > 0 || failFirstN > 0) {
            log.warn("CHAOS: fake payment provider FAIL_RATE={} LATENCY_MS={} FAIL_FIRST_N={}",
                    failRate, latencyMs, failFirstN);
        }
        return new FakePaymentProvider(failRate, Duration.ofMillis(latencyMs), failFirstN, observations);
    }

    @Bean
    PaymentRequestedHandler paymentRequestedHandler(IdempotentConsumer inbox, PaymentRepository payments,
                                                    FakePaymentProvider provider, OutboxWriter outbox,
                                                    EventEnvelopeCodec codec) {
        return new PaymentRequestedHandler(inbox, payments, provider, outbox, codec);
    }

    @Bean
    PaymentRequestedListener paymentRequestedListener(EventEnvelopeCodec codec, PaymentRequestedHandler handler) {
        return new PaymentRequestedListener(codec, handler,
                new RetryTopicGate(PaymentRequestedListener.GROUP, Clock.systemUTC()));
    }

    // ---- Phase 5: retry topic and DLQ for this consumer (failure mode 7) ----

    @Bean
    DefaultErrorHandler consumerErrorHandler(KafkaTemplate<String, String> kafka, MeterRegistry meters,
                                             @Value("${messaging.retry.max-attempts:4}") int maxAttempts,
                                             @Value("${messaging.retry.initial-backoff:1s}") Duration initialBackoff,
                                             @Value("${messaging.retry.max-backoff:30s}") Duration maxBackoff,
                                             @Value("${demo.naive.poison-message:false}") boolean naive) {
        return ConsumerErrorHandlers.forConsumerGroup(naive, kafka, PaymentRequestedListener.GROUP,
                new RetryPolicy(maxAttempts, initialBackoff, 2.0, maxBackoff), meters);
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
