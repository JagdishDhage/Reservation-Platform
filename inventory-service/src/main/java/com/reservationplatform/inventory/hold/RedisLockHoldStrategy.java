package com.reservationplatform.inventory.hold;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

/**
 * EXPERIMENT, NOT A FIX. Enabled only with {@code demo.experiment.redis-lock=true}.
 *
 * <p>Wraps the naive read-then-write code in a Redis lock ({@code SET key token NX PX ttl}).
 * This is the "obvious" fix people reach for, and it is implemented carefully here: a random
 * token per holder, and release only if we still own the lock (compare-and-delete in Lua).
 * It still fails, for one reason that cannot be coded away:
 *
 * <p><b>The lock has a TTL, and the holder cannot know when it has expired.</b> If the holder
 * pauses for longer than the TTL (a GC pause, a slow disk, a stalled network call), Redis
 * deletes the lock and gives it to the next request. Now two requests are inside the
 * "critical section" at once, both having read {@code available = 1}, and the slot is
 * oversold. Without a TTL, a crashed holder would block the slot forever, so the TTL cannot
 * simply be removed.
 *
 * <p>The textbook remedy is a fencing token: the lock hands out an increasing number and the
 * database rejects writes carrying an old number. But that check has to happen in the database,
 * in the same statement as the write. At that point the database is doing the protecting and the
 * lock adds nothing. That is why {@link ConditionalUpdateHoldStrategy} is the fix.
 */
public class RedisLockHoldStrategy implements HoldStrategy {

    /** Delete the lock only if it still holds OUR token, so we never release someone else's lock. */
    private static final DefaultRedisScript<Long> RELEASE_IF_OWNER = new DefaultRedisScript<>("""
            if redis.call('get', KEYS[1]) == ARGV[1] then
                return redis.call('del', KEYS[1])
            else
                return 0
            end
            """, Long.class);

    private static final Duration RETRY_INTERVAL = Duration.ofMillis(5);

    private final StringRedisTemplate redis;
    private final NaiveReadThenWriteHoldStrategy naive;
    private final Duration lockTtl;
    private final Duration acquireTimeout;
    private final Runnable pauseWhileHoldingLock;

    /**
     * @param pauseWhileHoldingLock runs inside the critical section, between the read and the
     *        write. A no-op in the running service; tests use it to simulate a paused holder.
     */
    public RedisLockHoldStrategy(StringRedisTemplate redis, NaiveReadThenWriteHoldStrategy naive,
                                 Duration lockTtl, Duration acquireTimeout, Runnable pauseWhileHoldingLock) {
        this.redis = redis;
        this.naive = naive;
        this.lockTtl = lockTtl;
        this.acquireTimeout = acquireTimeout;
        this.pauseWhileHoldingLock = pauseWhileHoldingLock;
    }

    @Override
    public HoldResult hold(UUID slotId, UUID reservationId) {
        String key = "lock:slot:" + slotId;
        String token = UUID.randomUUID().toString();
        acquire(key, token);
        try {
            // The naive code opens AND commits its transaction in here, so the write is visible
            // before the lock is released. (Committing after release would break even without
            // any pause.)
            return naive.hold(slotId, reservationId, pauseWhileHoldingLock);
        } finally {
            redis.execute(RELEASE_IF_OWNER, List.of(key), token);
        }
    }

    private void acquire(String key, String token) {
        long deadline = System.nanoTime() + acquireTimeout.toNanos();
        while (!Boolean.TRUE.equals(redis.opsForValue().setIfAbsent(key, token, lockTtl))) {
            if (System.nanoTime() > deadline) {
                throw new LockAcquisitionTimeoutException(key, acquireTimeout);
            }
            sleep(RETRY_INTERVAL);
        }
    }

    private static void sleep(Duration duration) {
        try {
            Thread.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for lock", e);
        }
    }

    /** Could not get the lock in time: the caller should retry later (HTTP 503). */
    public static class LockAcquisitionTimeoutException extends RuntimeException {
        public LockAcquisitionTimeoutException(String key, Duration timeout) {
            super("Could not acquire " + key + " within " + timeout.toMillis() + " ms");
        }
    }
}
