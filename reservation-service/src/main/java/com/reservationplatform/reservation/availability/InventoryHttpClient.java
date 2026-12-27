package com.reservationplatform.reservation.availability;

import java.util.UUID;

import org.springframework.web.client.RestClient;

/** The raw HTTP call: {@code GET /slots/{id}/availability} on inventory. No resilience here. */
public class InventoryHttpClient {

    private final RestClient http;

    public InventoryHttpClient(RestClient http) {
        this.http = http;
    }

    record Availability(UUID slotId, int available) {
    }

    /** Throws on any failure: timeout, connection refused, 404 (unknown slot), 5xx. */
    public int available(UUID slotId) {
        Availability answer = http.get().uri("/slots/{id}/availability", slotId).retrieve().body(Availability.class);
        if (answer == null) {
            throw new IllegalStateException("empty availability answer for slot " + slotId);
        }
        return answer.available();
    }
}
