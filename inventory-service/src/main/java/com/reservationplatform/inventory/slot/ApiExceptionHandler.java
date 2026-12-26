package com.reservationplatform.inventory.slot;

import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import com.reservationplatform.inventory.hold.RedisLockHoldStrategy.LockAcquisitionTimeoutException;

/** Maps domain exceptions to RFC 9457 problem responses. Validation errors are handled by Spring. */
@RestControllerAdvice
public class ApiExceptionHandler {

    @ExceptionHandler(SlotNotFoundException.class)
    public ProblemDetail slotNotFound(SlotNotFoundException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
    }

    /** Only reachable in the Redis lock experiment: tell the client to retry later. */
    @ExceptionHandler(LockAcquisitionTimeoutException.class)
    public ProblemDetail lockTimeout(LockAcquisitionTimeoutException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, e.getMessage());
    }
}
