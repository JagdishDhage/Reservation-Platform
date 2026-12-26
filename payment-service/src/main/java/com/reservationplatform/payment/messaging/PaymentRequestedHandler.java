package com.reservationplatform.payment.messaging;

import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.inbox.IdempotentConsumer;
import com.reservationplatform.common.outbox.OutboxWriter;
import com.reservationplatform.payment.payment.FakePaymentProvider;
import com.reservationplatform.payment.payment.FakePaymentProvider.ProviderResult;
import com.reservationplatform.payment.payment.Payment;
import com.reservationplatform.payment.payment.PaymentRepository;
import com.reservationplatform.payment.payment.PaymentStatus;

/**
 * Charges once per reservation, however many times it is asked. Three layers:
 * <ol>
 *   <li><b>Inbox</b>: the same event (same eventId) delivered again is skipped.</li>
 *   <li><b>Existing payment</b>: a NEW event for an already-paid reservation (another eventId,
 *       e.g. the orchestrator asked again) does not charge; it repeats the recorded outcome, so
 *       the asker still gets an answer.</li>
 *   <li><b>{@code payment.reservation_id UNIQUE}</b> plus the provider's idempotency key: if two
 *       such events race, both may call the provider, but the key makes the second call return
 *       the first answer without charging, and the unique constraint rejects the second insert.
 *       That transaction rolls back and Kafka redelivers it; the retry then takes layer 2.</li>
 * </ol>
 *
 * <p>Trade-off, stated honestly: the provider is called inside the DB transaction, so a slow
 * provider holds a DB connection for {@code LATENCY_MS}. With a real provider you would record a
 * PENDING payment, commit, call the provider, then record the outcome; the idempotency key keeps
 * that safe across crashes. Here the provider is in-process and that extra state adds nothing to
 * what the demos show.
 */
public class PaymentRequestedHandler {

    private static final Logger log = LoggerFactory.getLogger(PaymentRequestedHandler.class);

    private final IdempotentConsumer inbox;
    private final PaymentRepository payments;
    private final FakePaymentProvider provider;
    private final OutboxWriter outbox;
    private final EventEnvelopeCodec codec;

    public PaymentRequestedHandler(IdempotentConsumer inbox, PaymentRepository payments,
                                   FakePaymentProvider provider, OutboxWriter outbox, EventEnvelopeCodec codec) {
        this.inbox = inbox;
        this.payments = payments;
        this.provider = provider;
        this.outbox = outbox;
        this.codec = codec;
    }

    /** @return true if this delivery had an effect, false if it was a duplicate. */
    public boolean handle(EventEnvelope event) {
        Events.PaymentRequested request = codec.mapper().treeToValue(event.payload(), Events.PaymentRequested.class);
        return inbox.processOnce(event.eventId(), event.type(), () -> chargeOnce(request));
    }

    private void chargeOnce(Events.PaymentRequested request) {
        Payment payment = payments.findByReservationId(request.reservationId()).orElse(null);
        if (payment != null) {
            log.info("Reservation {} already has a {} payment; repeating the outcome, not charging again",
                    request.reservationId(), payment.status());
        } else {
            payment = record(request, provider.charge(request.reservationId(), request.amountCents()));
            payments.insert(payment);
        }
        announce(payment);
    }

    private static Payment record(Events.PaymentRequested request, ProviderResult result) {
        return new Payment(UUID.randomUUID(), request.reservationId(),
                result.approved() ? PaymentStatus.SUCCEEDED : PaymentStatus.FAILED,
                request.amountCents(), result.providerRef(), result.declineReason());
    }

    private void announce(Payment payment) {
        if (payment.status() == PaymentStatus.SUCCEEDED) {
            outbox.append(Topics.PAYMENT_EVENTS, Events.PAYMENT_SUCCEEDED, payment.reservationId(),
                    new Events.PaymentSucceeded(payment.reservationId(), payment.id(), payment.providerRef()));
        } else {
            outbox.append(Topics.PAYMENT_EVENTS, Events.PAYMENT_FAILED, payment.reservationId(),
                    new Events.PaymentFailed(payment.reservationId(), payment.id(), payment.failureReason()));
        }
    }
}
