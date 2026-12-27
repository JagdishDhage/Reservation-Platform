package com.reservationplatform.inventory.chaos;

import java.time.Duration;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

/**
 * Demo-only switches. Under {@code /internal}, which the gateway does not route: only reachable
 * from inside the network (and from the host in the local compose stack, for the demos).
 */
@RestController
@RequestMapping("/internal/chaos")
public class ChaosController {

    private static final Logger log = LoggerFactory.getLogger(ChaosController.class);

    private final AvailabilityLatency latency;

    public ChaosController(AvailabilityLatency latency) {
        this.latency = latency;
    }

    public record LatencyRequest(@NotNull @Min(0) @Max(60_000) Long ms) {
    }

    @PutMapping("/availability-latency")
    public Map<String, Long> setLatency(@Valid @RequestBody LatencyRequest request) {
        latency.set(Duration.ofMillis(request.ms()));
        log.warn("CHAOS: GET /slots/{{id}}/availability now takes an extra {} ms", request.ms());
        return Map.of("ms", latency.millis());
    }

    @GetMapping("/availability-latency")
    public Map<String, Long> getLatency() {
        return Map.of("ms", latency.millis());
    }
}
