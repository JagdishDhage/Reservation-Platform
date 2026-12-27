package com.reservationplatform.inventory.slot;

import java.net.URI;
import java.util.UUID;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.reservationplatform.inventory.chaos.AvailabilityLatency;
import com.reservationplatform.inventory.hold.HoldResult;
import com.reservationplatform.inventory.hold.HoldStrategy;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

/**
 * Synchronous HTTP API for Phase 1. From Phase 2 on, holds are mostly triggered by events,
 * but these endpoints stay: they are what the concurrency tests and k6 hit directly.
 */
@RestController
@RequestMapping("/slots")
public class SlotController {

    private final SlotService slots;
    private final HoldStrategy holdStrategy;
    private final AvailabilityLatency chaosLatency;

    public SlotController(SlotService slots, HoldStrategy holdStrategy, AvailabilityLatency chaosLatency) {
        this.slots = slots;
        this.holdStrategy = holdStrategy;
        this.chaosLatency = chaosLatency;
    }

    /** Small answer for reservation's pre-check (Phase 5). A hint, not a promise: holds decide. */
    public record Availability(UUID slotId, int available) {
    }

    public record CreateSlotRequest(@NotNull @Positive @Max(100_000) Integer capacity) {
    }

    public record ReservationRequest(@NotNull UUID reservationId) {
    }

    public record HoldResponse(UUID slotId, UUID reservationId, HoldResult result) {
    }

    public record ReleaseResponse(UUID slotId, UUID reservationId, SlotService.ReleaseResult result) {
    }

    @PostMapping
    public ResponseEntity<SlotView> create(@Valid @RequestBody CreateSlotRequest request) {
        SlotView slot = slots.create(request.capacity());
        return ResponseEntity.created(URI.create("/slots/" + slot.id())).body(slot);
    }

    @GetMapping("/{id}")
    public SlotView get(@PathVariable UUID id) {
        return slots.get(id);
    }

    /**
     * Called by reservation-service before it accepts a request (the one synchronous call between
     * services). Served from the slot cache. The chaos switch can make it slow (failure mode 8).
     */
    @GetMapping("/{id}/availability")
    public Availability availability(@PathVariable UUID id) {
        chaosLatency.apply();
        return new Availability(id, slots.get(id).available());
    }

    /**
     * 200 for HELD and ALREADY_HELD: a retry gets the same success answer as the first call.
     * 409 for NO_SLOT: the request is valid, but conflicts with the slot's state (sold out).
     */
    @PostMapping("/{id}/hold")
    public ResponseEntity<HoldResponse> hold(@PathVariable UUID id, @Valid @RequestBody ReservationRequest request) {
        HoldResult result = holdStrategy.hold(id, request.reservationId());
        HttpStatus status = switch (result) {
            case HELD, ALREADY_HELD -> HttpStatus.OK;
            case NO_SLOT -> HttpStatus.CONFLICT;
            case SLOT_NOT_FOUND -> throw new SlotNotFoundException(id);
        };
        return ResponseEntity.status(status).body(new HoldResponse(id, request.reservationId(), result));
    }

    @PostMapping("/{id}/release")
    public ReleaseResponse release(@PathVariable UUID id, @Valid @RequestBody ReservationRequest request) {
        return new ReleaseResponse(id, request.reservationId(), slots.release(id, request.reservationId()));
    }
}
