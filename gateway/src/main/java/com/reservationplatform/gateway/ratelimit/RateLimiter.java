package com.reservationplatform.gateway.ratelimit;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.bucket4j.Bandwidth;
import io.github.bucket4j.BucketConfiguration;
import io.github.bucket4j.ConsumptionProbe;
import io.github.bucket4j.distributed.ExpirationAfterWriteStrategy;
import io.github.bucket4j.distributed.proxy.ProxyManager;
import io.github.bucket4j.redis.lettuce.Bucket4jLettuce;

/**
 * Redis job 1: distributed token buckets (Bucket4j). Each bucket holds up to N tokens and refills
 * N per period; a request takes one token or is refused. The bucket state lives in Redis, so every
 * gateway instance shares the same limits. Bucket4j updates it with compare-and-swap, so two
 * instances cannot both spend the last token.
 *
 * <p>Redis down or slow: the limiter FAILS OPEN. The request is allowed and a warning is logged
 * (at most every 10 s). Rate limiting protects capacity, it is not correctness: during an outage
 * it is better to serve everyone than to refuse everyone.
 */
public class RateLimiter {

    private static final Logger log = LoggerFactory.getLogger(RateLimiter.class);
    private static final long LOG_EVERY_NANOS = Duration.ofSeconds(10).toNanos();

    private final LazyRedisConnection redis;
    private final Duration redisTimeout;
    private volatile ProxyManager<String> buckets;
    private final AtomicLong lastWarning = new AtomicLong(System.nanoTime() - LOG_EVERY_NANOS);

    RateLimiter(LazyRedisConnection redis, Duration redisTimeout) {
        this.redis = redis;
        this.redisTimeout = redisTimeout;
    }

    /** Takes one token from the bucket {@code key}. */
    public Decision tryConsume(String key, RateLimitProperties.Limit limit) {
        try {
            ConsumptionProbe probe = buckets().builder()
                    .build(key, () -> configuration(limit))
                    .tryConsumeAndReturnRemaining(1);
            return probe.isConsumed()
                    ? Decision.consumed(probe.getRemainingTokens())
                    : Decision.rejected(Duration.ofNanos(probe.getNanosToWaitForRefill()));
        } catch (RuntimeException e) {
            warnRateLimited(e);
            return Decision.skipped();
        }
    }

    private ProxyManager<String> buckets() {
        ProxyManager<String> current = buckets;
        if (current == null) {
            synchronized (this) {
                if (buckets == null) {
                    buckets = Bucket4jLettuce.casBasedBuilder(redis.get())
                            .requestTimeout(redisTimeout)
                            // A bucket's Redis key expires once it would be full again: idle users cost nothing.
                            .expirationAfterWrite(ExpirationAfterWriteStrategy.basedOnTimeForRefillingBucketUpToMax(Duration.ofSeconds(10)))
                            .build();
                }
                current = buckets;
            }
        }
        return current;
    }

    private static BucketConfiguration configuration(RateLimitProperties.Limit limit) {
        return BucketConfiguration.builder()
                .addLimit(Bandwidth.builder().capacity(limit.requests()).refillGreedy(limit.requests(), limit.period()).build())
                .build();
    }

    private void warnRateLimited(RuntimeException e) {
        long now = System.nanoTime();
        long last = lastWarning.get();
        if (now - last >= LOG_EVERY_NANOS && lastWarning.compareAndSet(last, now)) {
            log.warn("Rate limiter cannot reach Redis; allowing requests without limits (fail open): {}", e.toString());
        }
    }

    /**
     * @param allowed    whether the request may go on
     * @param retryAfter how long until a token is free (only when refused)
     * @param failedOpen true when Redis could not be asked and the request was let through
     */
    public record Decision(boolean allowed, long remaining, Duration retryAfter, boolean failedOpen) {

        static Decision consumed(long remaining) {
            return new Decision(true, remaining, Duration.ZERO, false);
        }

        static Decision rejected(Duration retryAfter) {
            return new Decision(false, 0, retryAfter, false);
        }

        static Decision skipped() {
            return new Decision(true, -1, Duration.ZERO, true);
        }
    }
}
