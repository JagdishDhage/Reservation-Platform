package com.reservationplatform.reservation.idempotency;

/**
 * A request with this Idempotency-Key is still in flight (or failed) and no result is available
 * yet. The client should retry the same request later (HTTP 409).
 */
public class IdempotencyConflictException extends RuntimeException {

    public IdempotencyConflictException(String key) {
        super("A request with Idempotency-Key '" + key + "' is still in progress; retry later");
    }
}
