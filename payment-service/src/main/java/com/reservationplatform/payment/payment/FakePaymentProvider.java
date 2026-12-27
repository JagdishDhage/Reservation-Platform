package com.reservationplatform.payment.payment;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;

/**
 * Stands in for a card processor such as Stripe, with chaos switches for the demos:
 * <ul>
 *   <li>{@code FAIL_RATE} (0 to 1): chance that a charge is declined.</li>
 *   <li>{@code LATENCY_MS}: delay before each answer, like a slow network call.</li>
 *   <li>{@code FAIL_FIRST_N}: the first N charges are declined, whatever the rate. Gives tests a
 *       predictable failure without randomness.</li>
 * </ul>
 *
 * <p>Like real providers, it honours an <b>idempotency key</b> (we pass the reservationId): a
 * second call with the same key returns the first answer and does NOT charge again. This is what
 * protects the customer if payment-service crashes after charging but before committing, and then
 * handles the same request again. Real providers keep these keys for a limited time (Stripe: 24 h);
 * this fake keeps them in memory for the life of the process.
 *
 * <p>Phase 6: each call is an observation named {@code payment.provider.charge}. That gives a span
 * of its own in the trace (so injected {@code LATENCY_MS} shows up as one long bar you can point
 * at) and a timer metric of the same name.
 */
public class FakePaymentProvider {

    private final double failRate;
    private final Duration latency;
    private final int failFirstN;
    private final AtomicInteger charges = new AtomicInteger();
    private final Map<UUID, ProviderResult> answersByKey = new ConcurrentHashMap<>();
    private final ObservationRegistry observations;

    public FakePaymentProvider(double failRate, Duration latency, int failFirstN) {
        this(failRate, latency, failFirstN, ObservationRegistry.NOOP);
    }

    public FakePaymentProvider(double failRate, Duration latency, int failFirstN, ObservationRegistry observations) {
        if (failRate < 0 || failRate > 1) {
            throw new IllegalArgumentException("FAIL_RATE must be between 0 and 1, was " + failRate);
        }
        this.failRate = failRate;
        this.latency = latency;
        this.failFirstN = failFirstN;
        this.observations = observations;
    }

    public ProviderResult charge(UUID idempotencyKey, long amountCents) {
        return Observation.createNotStarted("payment.provider.charge", observations)
                .lowCardinalityKeyValue("provider", "fake")
                .highCardinalityKeyValue("reservation.id", idempotencyKey.toString())
                .observe(() -> {
                    sleep(latency);
                    return answersByKey.computeIfAbsent(idempotencyKey, key -> decide(amountCents));
                });
    }

    /** How many distinct charges were attempted: repeats with a known key are not counted. */
    public int chargeCount() {
        return charges.get();
    }

    private ProviderResult decide(long amountCents) {
        int number = charges.incrementAndGet();
        if (number <= failFirstN) {
            return ProviderResult.declined("FAIL_FIRST_N (charge " + number + " of " + failFirstN + ")");
        }
        if (ThreadLocalRandom.current().nextDouble() < failRate) {
            return ProviderResult.declined("CARD_DECLINED (simulated, FAIL_RATE=" + failRate + ")");
        }
        return ProviderResult.approved("fake_ch_" + UUID.randomUUID());
    }

    private static void sleep(Duration duration) {
        if (duration.isZero()) {
            return;
        }
        try {
            Thread.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted during simulated provider latency", e);
        }
    }

    /** @param providerRef set when approved; @param declineReason set when declined. */
    public record ProviderResult(boolean approved, String providerRef, String declineReason) {

        static ProviderResult approved(String providerRef) {
            return new ProviderResult(true, providerRef, null);
        }

        static ProviderResult declined(String reason) {
            return new ProviderResult(false, null, reason);
        }
    }
}
