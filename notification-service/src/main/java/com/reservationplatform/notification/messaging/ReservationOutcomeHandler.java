package com.reservationplatform.notification.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.inbox.IdempotentConsumer;
import com.reservationplatform.notification.notification.NotificationRepository;

/**
 * Sends the customer an email (here: a log line) when their reservation is confirmed or cancelled.
 * The inbox row and the notification row are written in one transaction, so a redelivered event
 * sends nothing (CLAUDE.md hard rule 3).
 *
 * <p>Known gap, accepted for a log-only "email": the log line is written inside the transaction,
 * so a rollback after it would log an email that was never recorded. A real mail sender would be
 * called after commit, with the provider's own idempotency key (like payment-service does).
 */
public class ReservationOutcomeHandler {

    private static final Logger log = LoggerFactory.getLogger(ReservationOutcomeHandler.class);

    private final IdempotentConsumer inbox;
    private final NotificationRepository notifications;
    private final EventEnvelopeCodec codec;

    public ReservationOutcomeHandler(IdempotentConsumer inbox, NotificationRepository notifications,
                                     EventEnvelopeCodec codec) {
        this.inbox = inbox;
        this.notifications = notifications;
        this.codec = codec;
    }

    /** @return true if this call sent the notification, false if the event was already handled. */
    public boolean handle(EventEnvelope event) {
        return switch (event.type()) {
            case Events.RESERVATION_CONFIRMED -> {
                var confirmed = codec.mapper().treeToValue(event.payload(), Events.ReservationConfirmed.class);
                yield inbox.processOnce(event.eventId(), event.type(), () -> {
                    notifications.recordSent(event.eventId(), confirmed.reservationId(), confirmed.userId(),
                            "RESERVATION_CONFIRMED");
                    log.info("Email sent to user {}: reservation {} is CONFIRMED", confirmed.userId(),
                            confirmed.reservationId());
                });
            }
            case Events.RESERVATION_CANCELLED -> {
                var cancelled = codec.mapper().treeToValue(event.payload(), Events.ReservationCancelled.class);
                yield inbox.processOnce(event.eventId(), event.type(), () -> {
                    notifications.recordSent(event.eventId(), cancelled.reservationId(), cancelled.userId(),
                            "RESERVATION_CANCELLED");
                    log.info("Email sent to user {}: reservation {} is CANCELLED ({})", cancelled.userId(),
                            cancelled.reservationId(), cancelled.reason());
                });
            }
            default -> false;
        };
    }
}
