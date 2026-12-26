package com.reservationplatform.reservation.idempotency;

import java.time.Duration;
import java.util.Optional;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;

import com.reservationplatform.reservation.reservation.ReservationRepository;
import com.reservationplatform.reservation.reservation.ReservationView;

import tools.jackson.databind.json.JsonMapper;

/**
 * THE FIX for failure mode 2 (double submit): the same Idempotency-Key always yields the same,
 * single reservation.
 *
 * <p>Two layers (ADR 0004):
 * <ol>
 *   <li><b>Redis, the fast path.</b> {@code SET idem:<key> IN_PROGRESS NX PX 30000}: only the
 *       first request wins and does the work, then replaces the marker with its response. A
 *       concurrent duplicate sees IN_PROGRESS and waits for that stored response instead of
 *       doing the work again. A later retry gets the stored response immediately.</li>
 *   <li><b>Postgres, the guarantee.</b> {@code reservation.idempotency_key UNIQUE}. If Redis is
 *       down, restarted or evicted the key, two requests can both reach the insert; the second
 *       fails on the constraint, and we return the reservation the first one created.</li>
 * </ol>
 * Redis can only make this faster or slower, never wrong: losing every Redis key changes nothing
 * about correctness.
 */
public class IdempotencyGuard {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyGuard.class);
    static final String IN_PROGRESS = "IN_PROGRESS";
    private static final Duration POLL_INTERVAL = Duration.ofMillis(25);

    private final StringRedisTemplate redis;
    private final ReservationRepository reservations;
    private final JsonMapper json;
    private final Duration inProgressTtl;
    private final Duration responseTtl;
    private final Duration maxWaitForInFlight;

    public IdempotencyGuard(StringRedisTemplate redis, ReservationRepository reservations, JsonMapper json,
                            Duration inProgressTtl, Duration responseTtl, Duration maxWaitForInFlight) {
        this.redis = redis;
        this.reservations = reservations;
        this.json = json;
        this.inProgressTtl = inProgressTtl;
        this.responseTtl = responseTtl;
        this.maxWaitForInFlight = maxWaitForInFlight;
    }

    public ReservationView execute(String idempotencyKey, Supplier<ReservationView> action) {
        String redisKey = "idem:reservation:" + idempotencyKey;

        Boolean won = redisOrNull(() -> redis.opsForValue().setIfAbsent(redisKey, IN_PROGRESS, inProgressTtl));
        if (Boolean.FALSE.equals(won)) {
            // Someone else has (or had) this key: never do the work twice.
            return awaitStoredResponse(redisKey, idempotencyKey);
        }
        // won == TRUE (we own the key) or null (Redis unavailable: rely on Postgres alone).
        ReservationView response;
        try {
            response = action.get();
        } catch (DuplicateKeyException e) {
            // Backstop fired: another request with this key already inserted. Return its result.
            response = reservations.findByIdempotencyKey(idempotencyKey).orElseThrow(() -> e);
        } catch (RuntimeException e) {
            // The work failed: free the key so the client's retry can try again.
            if (Boolean.TRUE.equals(won)) {
                redisOrNull(() -> redis.delete(redisKey));
            }
            throw e;
        }
        if (Boolean.TRUE.equals(won)) {
            ReservationView stored = response;
            redisOrNull(() -> {
                redis.opsForValue().set(redisKey, json.writeValueAsString(stored), responseTtl);
                return Boolean.TRUE;
            });
        }
        return response;
    }

    /** Waits for the first request's stored response, polling Redis, then Postgres. */
    private ReservationView awaitStoredResponse(String redisKey, String idempotencyKey) {
        long deadline = System.nanoTime() + maxWaitForInFlight.toNanos();
        while (System.nanoTime() < deadline) {
            String value = redisOrNull(() -> redis.opsForValue().get(redisKey));
            if (value != null && !IN_PROGRESS.equals(value)) {
                return json.readValue(value, ReservationView.class);
            }
            if (value == null) {
                // Marker gone (first request failed, or Redis lost it). Postgres has the truth.
                Optional<ReservationView> committed = reservations.findByIdempotencyKey(idempotencyKey);
                if (committed.isPresent()) {
                    return committed.get();
                }
                throw new IdempotencyConflictException(idempotencyKey);
            }
            sleep();
        }
        return reservations.findByIdempotencyKey(idempotencyKey)
                .orElseThrow(() -> new IdempotencyConflictException(idempotencyKey));
    }

    /** Runs a Redis call; returns null instead of failing if Redis is unreachable. */
    private <T> T redisOrNull(Supplier<T> call) {
        try {
            return call.get();
        } catch (RedisConnectionFailureException e) {
            log.warn("Redis unavailable; idempotency falls back to the Postgres unique constraint: {}", e.getMessage());
            return null;
        } catch (DataAccessException e) {
            log.warn("Redis error; idempotency falls back to the Postgres unique constraint: {}", e.getMessage());
            return null;
        }
    }

    private static void sleep() {
        try {
            Thread.sleep(POLL_INTERVAL);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for an in-flight request", e);
        }
    }
}
