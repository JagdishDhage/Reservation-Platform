package com.reservationplatform.reservation.saga;

import java.time.Duration;
import java.util.UUID;

import com.reservationplatform.common.outbox.OutboxWriter;
import com.reservationplatform.reservation.messaging.Events;
import com.reservationplatform.reservation.messaging.Topics;
import com.reservationplatform.reservation.reservation.ReservationRepository;

/**
 * Sends ReleaseSlot, and keeps sending it with exponential backoff until inventory answers
 * SlotReleased or the attempts run out. Every method runs inside the caller's transaction, so the
 * outbox row and the retry bookkeeping commit together with the status change.
 *
 * <p>Backoff for attempt n (1-based): {@code min(initial * multiplier^(n-1), max)}. With the
 * defaults (1 s, x2, 5 attempts) ReleaseSlot goes out at about 0, 1, 3, 7 and 15 s, and the
 * reservation gives up at about 31 s. Why back off at all: if inventory is down, hammering it
 * in a tight loop only slows its recovery.
 */
public class Compensation {

    private final ReservationRepository reservations;
    private final OutboxWriter outbox;
    private final Duration initialBackoff;
    private final double multiplier;
    private final Duration maxBackoff;
    private final int maxAttempts;

    public Compensation(ReservationRepository reservations, OutboxWriter outbox, Duration initialBackoff,
                        double multiplier, Duration maxBackoff, int maxAttempts) {
        this.reservations = reservations;
        this.outbox = outbox;
        this.initialBackoff = initialBackoff;
        this.multiplier = multiplier;
        this.maxBackoff = maxBackoff;
        this.maxAttempts = maxAttempts;
    }

    /** Attempt 1, right when payment failed (or when a human replays). */
    void start(UUID reservationId, UUID slotId) {
        sendAttempt(reservationId, slotId, 1);
    }

    /** Called by the retrier for a reservation whose retry time has come. */
    void retry(UUID reservationId, UUID slotId, int attemptsSoFar) {
        sendAttempt(reservationId, slotId, attemptsSoFar + 1);
    }

    boolean exhausted(int attemptsSoFar) {
        return attemptsSoFar >= maxAttempts;
    }

    /** No more retries; park the command on the DLQ so a human can see and replay it. */
    void giveUp(UUID reservationId, UUID slotId) {
        int attempts = reservations.compensationAttempts(reservationId);
        reservations.stopCompensation(reservationId);
        outbox.append(Topics.RESERVATION_EVENTS_DLQ, Events.RELEASE_SLOT, reservationId,
                new Events.ParkedReleaseSlot(reservationId, slotId, attempts,
                        "no SlotReleased after " + attempts + " ReleaseSlot attempts"));
    }

    void finished(UUID reservationId) {
        reservations.stopCompensation(reservationId);
    }

    Duration backoff(int attempt) {
        double millis = initialBackoff.toMillis() * Math.pow(multiplier, attempt - 1);
        return Duration.ofMillis((long) Math.min(millis, maxBackoff.toMillis()));
    }

    private void sendAttempt(UUID reservationId, UUID slotId, int attempt) {
        outbox.append(Topics.RESERVATION_EVENTS, Events.RELEASE_SLOT, reservationId,
                new Events.ReleaseSlot(reservationId, slotId));
        reservations.scheduleCompensation(reservationId, attempt, backoff(attempt));
    }
}
