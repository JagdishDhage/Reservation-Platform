package com.reservationplatform.reservation.reservation;

import java.net.URI;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.reservationplatform.reservation.idempotency.IdempotencyConflictException;
import com.reservationplatform.reservation.reservation.ReservationService.ReservationNotFoundException;
import com.reservationplatform.reservation.saga.IllegalTransitionException;
import com.reservationplatform.reservation.saga.SagaOrchestrator;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

@RestController
@RequestMapping("/reservations")
public class ReservationController {

    private static final int MAX_KEY_LENGTH = 100;

    private final ReservationService service;
    private final SagaOrchestrator saga;
    private final boolean naiveDoubleSubmit;

    public ReservationController(ReservationService service, SagaOrchestrator saga,
                                 @Value("${demo.naive.double-submit:false}") boolean naiveDoubleSubmit) {
        this.service = service;
        this.saga = saga;
        this.naiveDoubleSubmit = naiveDoubleSubmit;
    }

    /**
     * The gateway sets X-User-Id from the verified JWT (and strips any copy the client sent).
     * userId stays in the body so the service can still be called directly inside the network
     * (tests, demos); when both are present they must match.
     */
    static final String USER_ID_HEADER = "X-User-Id";

    /** See {@link #USER_ID_HEADER} for how userId and the header relate. */
    public record CreateReservationRequest(@NotNull UUID userId, @NotNull UUID slotId,
                                           @NotNull @Positive @Max(10_000_000) Long amountCents) {
    }

    /**
     * 202 Accepted, not 201: the reservation exists, but the outcome (seat held or not) is decided
     * asynchronously by inventory. The client polls GET /reservations/{id}.
     */
    @PostMapping
    public ResponseEntity<ReservationView> create(
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @RequestHeader(value = USER_ID_HEADER, required = false) UUID callerId,
            @Valid @RequestBody CreateReservationRequest request) {
        if (callerId != null && !callerId.equals(request.userId())) {
            throw new NotYourReservationException("userId in the body is not the logged-in user");
        }
        NewReservation reservation = new NewReservation(request.userId(), request.slotId(), request.amountCents(),
                idempotencyKey);
        ReservationView view;
        if (naiveDoubleSubmit) {
            view = service.createWithoutIdempotencyCheck(reservation);
        } else {
            requireValidKey(idempotencyKey);
            view = service.createIdempotently(idempotencyKey, reservation);
        }
        return ResponseEntity.accepted().location(URI.create("/reservations/" + view.id())).body(view);
    }

    /**
     * Through the gateway, only the owner can read a reservation. Someone else's id answers 404,
     * not 403, so the API does not confirm which reservation ids exist.
     */
    @GetMapping("/{id}")
    public ReservationView get(@PathVariable UUID id,
                               @RequestHeader(value = USER_ID_HEADER, required = false) UUID callerId) {
        ReservationView view = service.get(id);
        if (callerId != null && !callerId.equals(view.userId())) {
            throw new ReservationNotFoundException(id);
        }
        return view;
    }

    /**
     * Operator action: retry the compensation of a COMPENSATION_FAILED reservation (after fixing
     * whatever made inventory fail). 409 for any other status. The gateway refuses this path for
     * every user (403), so it is reachable only from inside the network, by an operator.
     */
    @PostMapping("/{id}/compensation/replay")
    public ReservationView replayCompensation(@PathVariable UUID id) {
        service.get(id); // 404 if unknown
        saga.replayCompensation(id);
        return service.get(id);
    }

    private static void requireValidKey(String key) {
        if (key == null || key.isBlank() || key.length() > MAX_KEY_LENGTH) {
            throw new MissingIdempotencyKeyException();
        }
    }

    static class MissingIdempotencyKeyException extends RuntimeException {
        MissingIdempotencyKeyException() {
            super("Header Idempotency-Key is required (1 to " + MAX_KEY_LENGTH + " characters)");
        }
    }

    static class NotYourReservationException extends RuntimeException {
        NotYourReservationException(String message) {
            super(message);
        }
    }

    @ExceptionHandler(NotYourReservationException.class)
    ProblemDetail forbidden(NotYourReservationException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.FORBIDDEN, e.getMessage());
    }

    @ExceptionHandler(MissingIdempotencyKeyException.class)
    ProblemDetail missingKey(MissingIdempotencyKeyException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, e.getMessage());
    }

    @ExceptionHandler(IdempotencyConflictException.class)
    ProblemDetail inProgress(IdempotencyConflictException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
    }

    @ExceptionHandler(ReservationService.SlotSoldOutException.class)
    ProblemDetail soldOut(ReservationService.SlotSoldOutException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
    }

    @ExceptionHandler(ReservationNotFoundException.class)
    ProblemDetail notFound(ReservationNotFoundException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
    }

    @ExceptionHandler(IllegalTransitionException.class)
    ProblemDetail illegalTransition(IllegalTransitionException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
    }

    @ExceptionHandler(SimulatedCrashException.class)
    ProblemDetail crashed(SimulatedCrashException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.INTERNAL_SERVER_ERROR, e.getMessage());
    }
}
