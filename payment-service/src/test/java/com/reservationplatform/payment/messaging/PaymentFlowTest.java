package com.reservationplatform.payment.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.redpanda.RedpandaContainer;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.inbox.IdempotentConsumer;
import com.reservationplatform.common.outbox.OutboxWriter;
import com.reservationplatform.payment.PaymentTestcontainers;
import com.reservationplatform.payment.TopicReader;
import com.reservationplatform.payment.payment.FakePaymentProvider;
import com.reservationplatform.payment.payment.PaymentRepository;
import com.reservationplatform.payment.payment.PaymentStatus;

/**
 * PaymentRequested in, PaymentSucceeded/PaymentFailed out, through real Redpanda and Postgres.
 * The point of most tests: however often payment is asked, a reservation is charged at most once.
 */
@SpringBootTest
@Import(PaymentTestcontainers.class)
class PaymentFlowTest {

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    EventEnvelopeCodec codec;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    PaymentRepository payments;

    @Autowired
    FakePaymentProvider provider;

    @Autowired
    IdempotentConsumer inbox;

    @Autowired
    OutboxWriter outbox;

    /** The container itself: spring.kafka.bootstrap-servers still holds application.yml's localhost value. */
    @Autowired
    RedpandaContainer redpanda;

    @Test
    void anApprovedChargeIsRecordedAndAnnouncedAsPaymentSucceeded() {
        UUID reservationId = UUID.randomUUID();

        send(paymentRequested(reservationId));

        List<EventEnvelope> outcomes = outcomesFor(reservationId, 1);
        assertThat(outcomes).extracting(EventEnvelope::type).containsExactly(Events.PAYMENT_SUCCEEDED);
        assertThat(payments.findByReservationId(reservationId).orElseThrow().status()).isEqualTo(PaymentStatus.SUCCEEDED);
    }

    @Test
    void theSamePaymentRequestedDelivered50TimesChargesOnceAndAnswersOnce() {
        UUID reservationId = UUID.randomUUID();
        EventEnvelope request = paymentRequested(reservationId);
        int chargesBefore = provider.chargeCount();

        for (int i = 0; i < 50; i++) {
            send(request);
        }

        await().atMost(Duration.ofSeconds(20)).until(() -> isProcessed(request.eventId()));
        outcomesFor(reservationId, 1); // the answer reaches the topic
        // Every answer goes through the outbox, so its rows are the complete list of answers sent.
        // (Reading the topic for "no second answer" would depend on how long we wait.)
        assertThat(outboxAnswers(reservationId)).as("answers written").isEqualTo(1);
        assertThat(paymentRows(reservationId)).isEqualTo(1);
        assertThat(provider.chargeCount() - chargesBefore).as("provider charges").isEqualTo(1);
    }

    @Test
    void aSecondDifferentRequestForAPaidReservationRepeatsTheOutcomeWithoutCharging() {
        UUID reservationId = UUID.randomUUID();
        int chargesBefore = provider.chargeCount();

        send(paymentRequested(reservationId));
        outcomesFor(reservationId, 1);
        send(paymentRequested(reservationId)); // a NEW eventId: the inbox cannot recognise it

        List<EventEnvelope> outcomes = outcomesFor(reservationId, 2);
        assertThat(outcomes).extracting(EventEnvelope::type)
                .containsExactly(Events.PAYMENT_SUCCEEDED, Events.PAYMENT_SUCCEEDED);
        assertThat(paymentRows(reservationId)).isEqualTo(1);
        assertThat(provider.chargeCount() - chargesBefore).as("provider charges").isEqualTo(1);
    }

    @Test
    void aDeclinedChargeIsRecordedAsFailedAndAnnouncedAsPaymentFailed() {
        // A handler wired to a provider that declines everything; same inbox, DB and outbox.
        PaymentRequestedHandler declining = new PaymentRequestedHandler(inbox, payments,
                new FakePaymentProvider(1, Duration.ZERO, 0), outbox, codec);
        UUID reservationId = UUID.randomUUID();

        declining.handle(paymentRequested(reservationId));

        List<EventEnvelope> outcomes = outcomesFor(reservationId, 1);
        assertThat(outcomes).extracting(EventEnvelope::type).containsExactly(Events.PAYMENT_FAILED);
        assertThat(outcomes.getFirst().payload().get("reason").asString()).startsWith("CARD_DECLINED");
        assertThat(payments.findByReservationId(reservationId).orElseThrow().status()).isEqualTo(PaymentStatus.FAILED);
    }

    private EventEnvelope paymentRequested(UUID reservationId) {
        return EventEnvelope.newEvent(Events.PAYMENT_REQUESTED, reservationId, 1, null,
                codec.mapper().valueToTree(new Events.PaymentRequested(reservationId, 2500)));
    }

    private void send(EventEnvelope event) {
        kafka.send(Topics.RESERVATION_EVENTS, event.aggregateId().toString(), codec.toJson(event)).join();
    }

    private List<EventEnvelope> outcomesFor(UUID reservationId, int expected) {
        List<EventEnvelope> outcomes = outcomesFor(reservationId, expected, Duration.ofSeconds(20));
        assertThat(outcomes).hasSize(expected);
        return outcomes;
    }

    private List<EventEnvelope> outcomesFor(UUID reservationId, int expected, Duration maxWait) {
        return TopicReader.read(redpanda.getBootstrapServers(), Topics.PAYMENT_EVENTS,
                event -> reservationId.equals(event.aggregateId()), expected, maxWait);
    }

    private int outboxAnswers(UUID reservationId) {
        return jdbc.sql("SELECT count(*) FROM outbox WHERE aggregate_id = :id")
                .param("id", reservationId).query(Integer.class).single();
    }

    private int paymentRows(UUID reservationId) {
        return jdbc.sql("SELECT count(*) FROM payment WHERE reservation_id = :id")
                .param("id", reservationId).query(Integer.class).single();
    }

    private boolean isProcessed(UUID eventId) {
        return jdbc.sql("SELECT EXISTS (SELECT 1 FROM processed_message WHERE event_id = :id)")
                .param("id", eventId).query(Boolean.class).single();
    }
}
