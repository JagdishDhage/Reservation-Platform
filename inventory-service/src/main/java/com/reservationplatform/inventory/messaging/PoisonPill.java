package com.reservationplatform.inventory.messaging;

import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import com.reservationplatform.common.event.EventEnvelope;

/**
 * Chaos switch for failure mode 7. A real poison message is usually a bug meeting unusual input:
 * the consumer throws on it every single time, until someone ships a fix. To show that without
 * shipping a bug, the test and the demo mark chosen event ids as poison here: handling them throws
 * {@link SimulatedPoisonException} until {@link #cure()} ("the fix is deployed").
 *
 * <p>Empty by default; nothing in the running stack sets it. A message that is truly malformed
 * (not a valid envelope) needs no switch: it fails to parse, and that is never retried.
 */
public class PoisonPill {

    private final Set<UUID> poisoned = ConcurrentHashMap.newKeySet();

    public void poison(UUID eventId) {
        poisoned.add(eventId);
    }

    public void cure() {
        poisoned.clear();
    }

    void check(EventEnvelope event) {
        if (poisoned.contains(event.eventId())) {
            throw new SimulatedPoisonException("event " + event.eventId() + " triggers a (simulated) consumer bug");
        }
    }

    public static class SimulatedPoisonException extends RuntimeException {
        SimulatedPoisonException(String message) {
            super(message);
        }
    }
}
