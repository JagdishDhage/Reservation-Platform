package com.reservationplatform.payment.payment;

import java.util.UUID;

/** @param providerRef set when SUCCEEDED; @param failureReason set when FAILED. */
public record Payment(UUID id, UUID reservationId, PaymentStatus status, long amountCents,
                      String providerRef, String failureReason) {
}
