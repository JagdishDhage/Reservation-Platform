package com.reservationplatform.common.deadletter;

import java.time.Clock;

import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Used by every {@code .retry} listener before it hands a record back to the normal handler.
 *
 * <p>Two jobs:
 * <ol>
 *   <li>Several consumer groups read one topic (inventory and payment both read
 *       reservation.events), so they share one retry topic. A group only retries its OWN failures;
 *       the others are skipped.</li>
 *   <li>Wait until the record's not-before time: that wait is the backoff. The wait blocks this
 *       retry partition, which is acceptable: only failed records are here, and waits are
 *       seconds. (Spring's built-in retry topics avoid even that by using one topic per delay.)</li>
 * </ol>
 */
public class RetryTopicGate {

    private final String group;
    private final Clock clock;

    public RetryTopicGate(String group, Clock clock) {
        this.group = group;
        this.clock = clock;
    }

    /** @return false if the record belongs to another group's retries (skip it). */
    public boolean admit(ConsumerRecord<String, String> record) throws InterruptedException {
        if (!group.equals(DeadLetterHeaders.text(record.headers(), DeadLetterHeaders.FAILED_GROUP))) {
            return false;
        }
        String notBefore = DeadLetterHeaders.text(record.headers(), DeadLetterHeaders.NOT_BEFORE);
        if (notBefore != null) {
            long waitMillis = Long.parseLong(notBefore) - clock.millis();
            if (waitMillis > 0) {
                Thread.sleep(waitMillis);
            }
        }
        return true;
    }
}
