package com.reservationplatform.reservation.availability;

import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * NAIVE (failure mode 8, {@code demo.naive.cascading-failure=true}): the HTTP client has NO
 * timeout. If inventory takes 5 s, every reservation request holds a Tomcat thread for 5 s; at
 * 60 requests per second that is 300 threads, more than the 200 Tomcat has. Then reservation stops
 * answering anything, including requests that never touch inventory: the failure has spread.
 */
public class NaiveSlotAvailability implements SlotAvailability {

    private static final Logger log = LoggerFactory.getLogger(NaiveSlotAvailability.class);

    private final InventoryHttpClient inventory;

    public NaiveSlotAvailability(InventoryHttpClient inventory) {
        this.inventory = inventory;
    }

    @Override
    public Answer check(UUID slotId) {
        try {
            return inventory.available(slotId) > 0 ? Answer.HAS_SEATS : Answer.FULL;
        } catch (RuntimeException e) {
            log.debug("availability check failed for slot {}: {}", slotId, e.toString());
            return Answer.UNKNOWN;
        }
    }
}
