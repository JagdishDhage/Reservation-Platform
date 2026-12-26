package com.reservationplatform.payment.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.UUID;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;

import com.reservationplatform.payment.payment.FakePaymentProvider.ProviderResult;

/** The chaos switches do what the demos rely on. Plain unit test: no I/O involved. */
class FakePaymentProviderTest {

    @Test
    void failFirstNDeclinesExactlyTheFirstNChargesThenApproves() {
        FakePaymentProvider provider = new FakePaymentProvider(0, Duration.ZERO, 3);

        long declined = IntStream.range(0, 10)
                .mapToObj(i -> provider.charge(UUID.randomUUID(), 100))
                .filter(result -> !result.approved())
                .count();

        assertThat(declined).isEqualTo(3);
    }

    @Test
    void failRateZeroApprovesEverythingAndOneDeclinesEverything() {
        FakePaymentProvider never = new FakePaymentProvider(0, Duration.ZERO, 0);
        FakePaymentProvider always = new FakePaymentProvider(1, Duration.ZERO, 0);

        for (int i = 0; i < 100; i++) {
            assertThat(never.charge(UUID.randomUUID(), 100).approved()).isTrue();
            assertThat(always.charge(UUID.randomUUID(), 100).approved()).isFalse();
        }
    }

    @Test
    void theSameIdempotencyKeyReturnsTheFirstAnswerAndChargesOnce() {
        FakePaymentProvider provider = new FakePaymentProvider(0.5, Duration.ZERO, 0);
        UUID key = UUID.randomUUID();

        ProviderResult first = provider.charge(key, 100);
        for (int i = 0; i < 20; i++) {
            assertThat(provider.charge(key, 100)).isEqualTo(first);
        }
        assertThat(provider.chargeCount()).isEqualTo(1);
    }

    @Test
    void rejectsAFailRateOutsideZeroToOne() {
        assertThatThrownBy(() -> new FakePaymentProvider(1.5, Duration.ZERO, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
