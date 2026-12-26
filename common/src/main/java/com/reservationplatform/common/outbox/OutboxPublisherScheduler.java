package com.reservationplatform.common.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Runs the publisher on a fixed delay. Separate from {@link OutboxPublisher} so tests can turn the
 * schedule off ({@code outbox.publisher.scheduling-enabled=false}) and call the publisher by hand,
 * which is how they simulate "the app died before it published".
 */
public class OutboxPublisherScheduler {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisherScheduler.class);

    private final OutboxPublisher publisher;

    public OutboxPublisherScheduler(OutboxPublisher publisher) {
        this.publisher = publisher;
    }

    /** fixedDelay: the next run starts only after this one finished, so runs never overlap. */
    @Scheduled(fixedDelayString = "${outbox.publisher.interval:100ms}")
    public void publish() {
        try {
            publisher.publishPendingBatch();
        } catch (RuntimeException e) {
            // Never let one bad run kill the schedule; the rows stay pending and are retried.
            log.error("Outbox publisher run failed", e);
        }
    }
}
