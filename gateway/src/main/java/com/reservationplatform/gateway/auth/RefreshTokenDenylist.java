package com.reservationplatform.gateway.auth;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;

import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Redis job 4: revoked refresh tokens. A token is revoked by storing its {@code jti} with a TTL
 * equal to the time the token has left. After that the token is expired anyway, so the entry can
 * vanish: the denylist never grows beyond the tokens that are still alive.
 *
 * <p>Redis down: methods throw, and the caller refuses the refresh (fail CLOSED, 503). Unlike
 * rate limiting, letting a request through here could accept a token that was revoked, so we
 * must not guess. Access tokens keep working meanwhile (they are checked by signature only), so
 * users stay logged in for up to the access token lifetime (15 min).
 *
 * <p>Redis wiped: revoked-but-unexpired refresh tokens become usable again. That is the honest
 * cost of keeping this in Redis; short refresh lifetimes and rotation keep the window small.
 */
public class RefreshTokenDenylist {

    private final StringRedisTemplate redis;
    private final Clock clock;

    public RefreshTokenDenylist(StringRedisTemplate redis, Clock clock) {
        this.redis = redis;
        this.clock = clock;
    }

    static String key(String jti) {
        return "auth:denylist:" + jti;
    }

    /**
     * Revokes the token if it is not revoked yet. Atomic ({@code SET NX}), so when two requests try
     * to rotate the same refresh token at once, exactly one wins.
     *
     * @return true if this call revoked it, false if it was already revoked
     */
    public boolean revokeOnce(String jti, Instant expiresAt) {
        Duration ttl = Duration.between(Instant.now(clock), expiresAt);
        if (ttl.isNegative() || ttl.isZero()) {
            ttl = Duration.ofSeconds(1);
        }
        return Boolean.TRUE.equals(redis.opsForValue().setIfAbsent(key(jti), "revoked", ttl));
    }
}
