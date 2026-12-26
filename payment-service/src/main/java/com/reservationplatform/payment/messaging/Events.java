package com.reservationplatform.payment.messaging;

import java.util.UUID;

/** Event types and payloads payment reads or sends (its own copy; see reservation-service). */
public final class Events {

    public static final String PAYMENT_REQUESTED = "PaymentRequested";
    public static final String PAYMENT_SUCCEEDED = "PaymentSucceeded";
    public static final String PAYMENT_FAILED = "PaymentFailed";

    private Events() {
    }

    /** Read: sent by reservation-service (the saga orchestrator) once a seat is held. */
    public record PaymentRequested(UUID reservationId, long amountCents) {
    }

    public record PaymentSucceeded(UUID reservationId, UUID paymentId, String providerRef) {
    }

    public record PaymentFailed(UUID reservationId, UUID paymentId, String reason) {
    }
}
