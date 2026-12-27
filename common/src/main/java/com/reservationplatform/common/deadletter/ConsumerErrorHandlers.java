package com.reservationplatform.common.deadletter;

import java.time.Clock;
import java.util.Set;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import com.reservationplatform.common.event.EventSerializationException;

import io.micrometer.core.instrument.MeterRegistry;
import tools.jackson.core.JacksonException;

/** The two ways a consumer can react to an exception (failure mode 7). */
public final class ConsumerErrorHandlers {

    private static final Logger log = LoggerFactory.getLogger(ConsumerErrorHandlers.class);

    private ConsumerErrorHandlers() {
    }

    /**
     * The error handler every service puts on its listeners. A message that cannot be parsed
     * (envelope or payload) is never retried: it would fail the same way every time.
     *
     * @param naive {@code demo.naive.poison-message}
     */
    public static DefaultErrorHandler forConsumerGroup(boolean naive, KafkaTemplate<String, String> kafka, String group,
                                                       RetryPolicy policy, MeterRegistry meters) {
        if (naive) {
            return retryForever();
        }
        return routeToRetryOrDlq(new DeadLetterRouter(kafka, group, policy,
                Set.of(EventSerializationException.class, JacksonException.class), Clock.systemUTC(), meters));
    }

    /**
     * FIXED: no retry in place. The failed record goes straight to the router ({@code .retry} or
     * {@code .dlq}), the offset is committed, and the consumer moves on.
     */
    public static DefaultErrorHandler routeToRetryOrDlq(DeadLetterRouter router) {
        return new DefaultErrorHandler(router, new FixedBackOff(0, 0));
    }

    /**
     * NAIVE ({@code demo.naive.poison-message=true}): retry the same record in place, every second,
     * forever. Kafka delivers a partition in order, so nothing behind the bad record is handled
     * until it succeeds. For a poison message it never does: the partition is stuck.
     */
    public static DefaultErrorHandler retryForever() {
        log.warn("DEMO MODE: naive consumer error handling. A poison message WILL block its partition forever.");
        return new DefaultErrorHandler(new FixedBackOff(1000, FixedBackOff.UNLIMITED_ATTEMPTS));
    }
}
