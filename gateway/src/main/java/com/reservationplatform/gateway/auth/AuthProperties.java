package com.reservationplatform.gateway.auth;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Token settings and the fixed demo user list (no user database: Phase 4 only needs someone to
 * log in as). Passwords are plain text in config ON PURPOSE, because they are demo accounts; a
 * real system stores salted hashes (BCrypt) in its own user service.
 *
 * @param secret HMAC-SHA256 signing key, at least 32 bytes. The default in application.yml is for
 *               local use only; docker-compose and any real deployment set AUTH_JWT_SECRET.
 */
@ConfigurationProperties("auth")
public record AuthProperties(String issuer, String secret, Duration accessTokenTtl, Duration refreshTokenTtl,
                             List<DemoUser> demoUsers) {

    public record DemoUser(String username, String password, UUID userId) {
    }
}
