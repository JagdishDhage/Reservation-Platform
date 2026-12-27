package com.reservationplatform.common.deadletter;

import java.time.Duration;

/**
 * How often and how fast a failed record is retried before it is parked on the DLQ.
 *
 * @param maxAttempts total tries, the first delivery included (4 = 1 delivery + 3 retries)
 * @param initialBackoff wait before the first retry; each later retry waits {@code multiplier} times longer
 * @param maxBackoff cap on any single wait
 */
public record RetryPolicy(int maxAttempts, Duration initialBackoff, double multiplier, Duration maxBackoff) {

    public RetryPolicy {
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be at least 1");
        }
    }

    /** Defaults: 1 delivery + 3 retries after 1 s, 2 s and 4 s. */
    public static RetryPolicy defaults() {
        return new RetryPolicy(4, Duration.ofSeconds(1), 2.0, Duration.ofSeconds(30));
    }

    /** Wait before attempt number {@code nextAttempt} (2 for the first retry). */
    public Duration backoffBefore(int nextAttempt) {
        double millis = initialBackoff.toMillis() * Math.pow(multiplier, nextAttempt - 2);
        return Duration.ofMillis((long) Math.min(millis, maxBackoff.toMillis()));
    }

    public boolean exhaustedAfter(int attempts) {
        return attempts >= maxAttempts;
    }
}
