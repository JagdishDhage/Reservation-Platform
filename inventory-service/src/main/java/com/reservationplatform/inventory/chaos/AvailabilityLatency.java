package com.reservationplatform.inventory.chaos;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Chaos switch for failure mode 8: makes {@code GET /slots/{id}/availability} slow, as a sick
 * database or a long GC pause would. It blocks the request thread on purpose: that is what a
 * slow dependency really does to a servlet service, and it is what lets the failure spread.
 *
 * <p>Starts at {@code inventory.chaos.availability-latency-ms} (0 = off) and can be changed at
 * runtime through {@code PUT /internal/chaos/availability-latency}, so a demo can switch the
 * latency on and off while load is running.
 */
public class AvailabilityLatency {

    private final AtomicLong millis;

    public AvailabilityLatency(long initialMillis) {
        this.millis = new AtomicLong(initialMillis);
    }

    public void set(Duration latency) {
        millis.set(latency.toMillis());
    }

    public long millis() {
        return millis.get();
    }

    /** Sleeps for the configured latency (no-op when 0). */
    public void apply() {
        long wait = millis.get();
        if (wait > 0) {
            try {
                Thread.sleep(wait);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
