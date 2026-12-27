package com.reservationplatform.reservation.availability;

import java.util.UUID;

import org.springframework.web.client.HttpClientErrorException;

import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * FIXED (failure mode 8). Three guards around the call, outermost first:
 * <ol>
 *   <li><b>Bulkhead</b>: at most N calls to inventory at the same time (20). Call number 21 does
 *       not wait; it gets the fallback at once. So inventory can never hold more than 20 of our
 *       200 request threads, whatever happens to it.</li>
 *   <li><b>Circuit breaker</b>: watches the last 20 calls. When half or more failed, it OPENS: for
 *       the next 5 s no call is made at all (instant fallback), which also gives inventory room to
 *       recover. Then HALF_OPEN: 3 trial calls decide between CLOSED (healthy) and OPEN again.</li>
 *   <li><b>Timeout</b>: the HTTP client gives up after 500 ms (set on the client, see
 *       {@code AvailabilityConfig}). A timeout counts as a failure for the breaker.</li>
 * </ol>
 * <b>Fallback</b>: {@link Answer#UNKNOWN}, so the request is accepted and the saga's async hold
 * decides (ADR 0008). A 404 (unknown slot) is not inventory being sick: it does not count as a
 * failure, and also gives UNKNOWN (the saga answers SLOT_NOT_FOUND as before).
 */
public class ResilientSlotAvailability implements SlotAvailability {

    private final InventoryHttpClient inventory;
    private final Bulkhead bulkhead;
    private final CircuitBreaker breaker;
    private final MeterRegistry meters;

    public ResilientSlotAvailability(InventoryHttpClient inventory, Bulkhead bulkhead, CircuitBreaker breaker,
                                     MeterRegistry meters) {
        this.inventory = inventory;
        this.bulkhead = bulkhead;
        this.breaker = breaker;
        this.meters = meters;
    }

    @Override
    public Answer check(UUID slotId) {
        try {
            int available = Bulkhead.decorateSupplier(bulkhead,
                    CircuitBreaker.decorateSupplier(breaker, () -> inventory.available(slotId))).get();
            return available > 0 ? Answer.HAS_SEATS : Answer.FULL;
        } catch (BulkheadFullException e) {
            return fallback("bulkhead_full");
        } catch (CallNotPermittedException e) {
            return fallback("breaker_open");
        } catch (HttpClientErrorException.NotFound e) {
            return fallback("slot_not_found");
        } catch (RuntimeException e) {
            return fallback("call_failed");
        }
    }

    private Answer fallback(String reason) {
        meters.counter("reservation.availability.fallback", "reason", reason).increment();
        return Answer.UNKNOWN;
    }
}
