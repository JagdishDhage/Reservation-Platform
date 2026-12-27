package com.reservationplatform.common.deadletter;

import java.time.Clock;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.ListenerExecutionFailedException;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * Decides where a record that just failed goes next, and sends it there:
 * <ul>
 *   <li>{@code <topic>.retry}, with the attempt count and a not-before time (the backoff), if the
 *       error may go away and tries are left;</li>
 *   <li>{@code <topic>.dlq}, with the error and the attempt count, otherwise. A non-retryable
 *       error (a message that can never be parsed) goes there at once: retrying it only wastes
 *       time.</li>
 * </ul>
 * Either way the consumer then commits and moves on to the next record: one bad message no
 * longer blocks its partition.
 *
 * <p>The send is synchronous. If it fails (Kafka down), this method throws; Spring then does NOT
 * commit the offset and delivers the record again later. So a failed record is never lost
 * between the main topic and the retry/DLQ topic.
 */
public class DeadLetterRouter implements ConsumerRecordRecoverer {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterRouter.class);
    private static final int MAX_ERROR_MESSAGE = 500;

    private final KafkaTemplate<String, String> kafka;
    private final String group;
    private final RetryPolicy policy;
    private final Set<Class<? extends Throwable>> nonRetryable;
    private final Clock clock;
    private final MeterRegistry meters;

    public DeadLetterRouter(KafkaTemplate<String, String> kafka, String group, RetryPolicy policy,
                            Set<Class<? extends Throwable>> nonRetryable, Clock clock, MeterRegistry meters) {
        this.kafka = kafka;
        this.group = group;
        this.policy = policy;
        this.nonRetryable = nonRetryable;
        this.clock = clock;
        this.meters = meters;
    }

    @Override
    public void accept(ConsumerRecord<?, ?> failed, Exception exception) {
        Throwable cause = rootListenerCause(exception);
        String originalTopic = originalTopic(failed);
        int attempts = attemptsSoFar(failed) + 1;
        boolean retryable = isRetryable(cause);

        ProducerRecord<String, String> next;
        if (retryable && !policy.exhaustedAfter(attempts)) {
            Duration backoff = policy.backoffBefore(attempts + 1);
            next = copy(failed, DeadLetterTopics.retry(originalTopic), originalTopic, attempts, cause);
            DeadLetterHeaders.put(next.headers(), DeadLetterHeaders.NOT_BEFORE,
                    String.valueOf(clock.millis() + backoff.toMillis()));
            send(next);
            counter("messaging.retry.scheduled", originalTopic).increment();
            log.warn("{} failed attempt {} of {} on {}@{}:{} ({}); retrying in {} ms via {}", group, attempts,
                    policy.maxAttempts(), failed.topic(), failed.partition(), failed.offset(), cause.toString(),
                    backoff.toMillis(), next.topic());
        } else {
            next = copy(failed, DeadLetterTopics.dlq(originalTopic), originalTopic, attempts, cause);
            send(next);
            counter("messaging.dlq.parked", originalTopic).increment();
            log.error("{} parked {}@{}:{} on {} after {} attempt(s){}: {}", group, failed.topic(), failed.partition(),
                    failed.offset(), next.topic(), attempts, retryable ? "" : " (not retryable)", cause.toString());
        }
    }

    private ProducerRecord<String, String> copy(ConsumerRecord<?, ?> failed, String topic, String originalTopic,
                                                int attempts, Throwable cause) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, null,
                failed.key() == null ? null : failed.key().toString(),
                failed.value() == null ? null : failed.value().toString());
        // Keep the producer's own headers (traceparent in Phase 6); replace ours.
        failed.headers().forEach(h -> {
            if (!DeadLetterHeaders.isDeadLetterHeader(h.key())) {
                record.headers().add(h.key(), h.value());
            }
        });
        DeadLetterHeaders.put(record.headers(), DeadLetterHeaders.ORIGINAL_TOPIC, originalTopic);
        DeadLetterHeaders.put(record.headers(), DeadLetterHeaders.FAILED_GROUP, group);
        DeadLetterHeaders.put(record.headers(), DeadLetterHeaders.ATTEMPTS, String.valueOf(attempts));
        DeadLetterHeaders.put(record.headers(), DeadLetterHeaders.ERROR_CLASS, cause.getClass().getName());
        DeadLetterHeaders.put(record.headers(), DeadLetterHeaders.ERROR_MESSAGE, truncate(String.valueOf(cause.getMessage())));
        return record;
    }

    private void send(ProducerRecord<String, String> record) {
        try {
            kafka.send(record).get(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while sending to " + record.topic(), e);
        } catch (Exception e) {
            throw new IllegalStateException("Could not send failed record to " + record.topic(), e);
        }
    }

    /** A record read from a retry topic remembers its first topic in a header. */
    static String originalTopic(ConsumerRecord<?, ?> record) {
        String header = DeadLetterHeaders.text(record.headers(), DeadLetterHeaders.ORIGINAL_TOPIC);
        return header != null ? header : record.topic();
    }

    static int attemptsSoFar(ConsumerRecord<?, ?> record) {
        String header = DeadLetterHeaders.text(record.headers(), DeadLetterHeaders.ATTEMPTS);
        return header == null ? 0 : Integer.parseInt(header);
    }

    private boolean isRetryable(Throwable cause) {
        for (Throwable t = cause; t != null; t = t.getCause()) {
            for (Class<? extends Throwable> type : nonRetryable) {
                if (type.isInstance(t)) {
                    return false;
                }
            }
        }
        return true;
    }

    /** Spring wraps the listener's exception; classify and report the real one. */
    private static Throwable rootListenerCause(Exception exception) {
        Throwable t = exception;
        while (t instanceof ListenerExecutionFailedException && t.getCause() != null) {
            t = t.getCause();
        }
        return t;
    }

    private Counter counter(String name, String topic) {
        return Counter.builder(name).tag("topic", topic).tag("group", group).register(meters);
    }

    private static String truncate(String text) {
        return text.length() <= MAX_ERROR_MESSAGE ? text : text.substring(0, MAX_ERROR_MESSAGE) + "...";
    }
}
