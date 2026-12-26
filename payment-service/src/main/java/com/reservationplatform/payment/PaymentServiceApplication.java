package com.reservationplatform.payment;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;

import com.reservationplatform.common.OutboxAndInboxConfiguration;

/** Charges entry fees through a fake provider; idempotent. */
@SpringBootApplication
@Import(OutboxAndInboxConfiguration.class)
public class PaymentServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(PaymentServiceApplication.class, args);
    }
}
