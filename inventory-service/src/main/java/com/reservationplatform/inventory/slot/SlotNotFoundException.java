package com.reservationplatform.inventory.slot;

import java.util.UUID;

public class SlotNotFoundException extends RuntimeException {

    public SlotNotFoundException(UUID id) {
        super("Slot " + id + " not found");
    }
}
