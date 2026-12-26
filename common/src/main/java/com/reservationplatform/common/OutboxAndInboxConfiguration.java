package com.reservationplatform.common;

import java.time.Duration;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.transaction.support.TransactionTemplate;

import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.inbox.IdempotentConsumer;
import com.reservationplatform.common.outbox.OutboxPublisher;
import com.reservationplatform.common.outbox.OutboxPublisherScheduler;
import com.reservationplatform.common.outbox.OutboxWriter;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * Wires the outbox and inbox helpers. A service opts in explicitly with
 * {@code @Import(OutboxAndInboxConfiguration.class)}, so it is visible in the service's own code
 * which reliability machinery it uses (no hidden auto-configuration).
 *
 * <p>Properties:
 * <ul>
 *   <li>{@code outbox.publisher.scheduling-enabled} (default true): run the publisher on a schedule.</li>
 *   <li>{@code outbox.publisher.interval} (default 100ms): delay between runs.</li>
 *   <li>{@code outbox.publisher.batch-size} (default 100), {@code outbox.publisher.send-timeout} (default 10s).</li>
 * </ul>
 */
@Configuration(proxyBeanMethods = false)
@EnableScheduling
public class OutboxAndInboxConfiguration {

    @Bean
    EventEnvelopeCodec eventEnvelopeCodec() {
        return new EventEnvelopeCodec();
    }

    @Bean
    OutboxWriter outboxWriter(JdbcClient jdbc, EventEnvelopeCodec codec) {
        return new OutboxWriter(jdbc, codec);
    }

    @Bean
    OutboxPublisher outboxPublisher(JdbcClient jdbc, TransactionTemplate tx, KafkaTemplate<String, String> kafka,
                                    MeterRegistry meters,
                                    @Value("${outbox.publisher.batch-size:100}") int batchSize,
                                    @Value("${outbox.publisher.send-timeout:10s}") Duration sendTimeout) {
        return new OutboxPublisher(jdbc, tx, kafka, meters, batchSize, sendTimeout, () -> { });
    }

    @Bean
    @ConditionalOnProperty(name = "outbox.publisher.scheduling-enabled", havingValue = "true", matchIfMissing = true)
    OutboxPublisherScheduler outboxPublisherScheduler(OutboxPublisher publisher) {
        return new OutboxPublisherScheduler(publisher);
    }

    @Bean
    IdempotentConsumer idempotentConsumer(JdbcClient jdbc, TransactionTemplate tx) {
        return new IdempotentConsumer(jdbc, tx);
    }
}
