package com.reservationplatform.payment.messaging;

import java.time.Duration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.inbox.IdempotentConsumer;
import com.reservationplatform.common.outbox.OutboxWriter;
import com.reservationplatform.payment.payment.FakePaymentProvider;
import com.reservationplatform.payment.payment.PaymentRepository;

@Configuration
public class PaymentConfig {

    private static final Logger log = LoggerFactory.getLogger(PaymentConfig.class);

    /** Chaos switches come from the env vars FAIL_RATE, LATENCY_MS and FAIL_FIRST_N (see application.yml). */
    @Bean
    FakePaymentProvider fakePaymentProvider(@Value("${payment.provider.fail-rate}") double failRate,
                                            @Value("${payment.provider.latency-ms}") long latencyMs,
                                            @Value("${payment.provider.fail-first-n}") int failFirstN) {
        if (failRate > 0 || latencyMs > 0 || failFirstN > 0) {
            log.warn("CHAOS: fake payment provider FAIL_RATE={} LATENCY_MS={} FAIL_FIRST_N={}",
                    failRate, latencyMs, failFirstN);
        }
        return new FakePaymentProvider(failRate, Duration.ofMillis(latencyMs), failFirstN);
    }

    @Bean
    PaymentRequestedHandler paymentRequestedHandler(IdempotentConsumer inbox, PaymentRepository payments,
                                                    FakePaymentProvider provider, OutboxWriter outbox,
                                                    EventEnvelopeCodec codec) {
        return new PaymentRequestedHandler(inbox, payments, provider, outbox, codec);
    }

    @Bean
    PaymentRequestedListener paymentRequestedListener(EventEnvelopeCodec codec, PaymentRequestedHandler handler) {
        return new PaymentRequestedListener(codec, handler);
    }
}
