package com.reservationplatform.inventory.guard;

import java.util.List;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Redis job 5: a fast-path capacity guard. One Redis counter per slot,
 * {@code guard:slot:<id>:available}, roughly equal to the slot's free seats. When it says 0 or
 * less, a hold is rejected without touching the slot row in Postgres.
 *
 * <p>Why bother: when a popular slot sells out, every further request would still run the
 * conditional UPDATE, and all of them queue on that one row lock. The guard turns them away
 * before they join the queue.
 *
 * <p>Why it can never oversell: the guard only ever says NO. A YES always goes to Postgres's
 * conditional UPDATE, which alone decides. So:
 * <ul>
 *   <li>counter too HIGH (lost decrement, wrong on purpose): harmless, Postgres still says no;</li>
 *   <li>counter MISSING (Redis wiped or restarted) or Redis down: the guard is skipped;</li>
 *   <li>counter too LOW (a lost increment after a release): requests are turned away although a
 *       seat is free, until the next reconcile overwrites it from Postgres (every 10 s by
 *       default). That costs availability for a bounded time, never correctness of capacity.</li>
 * </ul>
 */
public class CapacityGuard {

    private static final Logger log = LoggerFactory.getLogger(CapacityGuard.class);

    /** Adjust only a counter that exists: INCRBY on a missing key would create a wrong value. */
    private static final RedisScript<Long> ADJUST_IF_PRESENT = RedisScript.of("""
            if redis.call('EXISTS', KEYS[1]) == 1 then
              return redis.call('INCRBY', KEYS[1], ARGV[1])
            end
            return nil
            """, Long.class);

    private final StringRedisTemplate redis;
    private final JdbcClient jdbc;

    public CapacityGuard(StringRedisTemplate redis, JdbcClient jdbc) {
        this.redis = redis;
        this.jdbc = jdbc;
    }

    static String key(UUID slotId) {
        return "guard:slot:" + slotId + ":available";
    }

    /** True only if the counter exists and is 0 or less. Any doubt (missing, Redis down) = false. */
    public boolean saysFull(UUID slotId) {
        try {
            String value = redis.opsForValue().get(key(slotId));
            return value != null && Long.parseLong(value) <= 0;
        } catch (DataAccessException e) {
            log.warn("Redis unavailable, capacity guard skipped for slot {}: {}", slotId, e.getMessage());
            return false;
        }
    }

    /** Applies a committed seat change (-1 hold, +1 release) to the counter, if it exists. */
    public void adjust(UUID slotId, int delta) {
        try {
            redis.execute(ADJUST_IF_PRESENT, List.of(key(slotId)), String.valueOf(delta));
        } catch (DataAccessException e) {
            // The counter may now drift. The next reconcile corrects it from Postgres.
            log.warn("Redis unavailable, capacity guard not adjusted for slot {}: {}", slotId, e.getMessage());
        }
    }

    /** Overwrites every counter with Postgres's {@code available}. Returns how many were written. */
    public int reconcileFromPostgres() {
        List<SlotAvailability> slots = jdbc.sql("SELECT id, available FROM slot")
                .query((rs, rowNum) -> new SlotAvailability(rs.getObject("id", UUID.class), rs.getInt("available")))
                .list();
        try {
            for (SlotAvailability slot : slots) {
                redis.opsForValue().set(key(slot.id()), String.valueOf(slot.available()));
            }
            return slots.size();
        } catch (DataAccessException e) {
            log.warn("Redis unavailable, capacity guard not reconciled: {}", e.getMessage());
            return 0;
        }
    }

    /** Test and demo hook: put a counter into a chosen (possibly wrong) state. */
    public void forceCounter(UUID slotId, long value) {
        redis.opsForValue().set(key(slotId), String.valueOf(value));
    }

    private record SlotAvailability(UUID id, int available) {
    }
}
