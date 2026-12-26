package com.reservationplatform.payment.payment;

/** A payment is recorded only once the provider answered, so it is either one or the other. */
public enum PaymentStatus {
    SUCCEEDED,
    FAILED
}
