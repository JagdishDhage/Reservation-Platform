package com.reservationplatform.gateway.auth;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import org.springframework.security.oauth2.jose.jws.MacAlgorithm;
import org.springframework.security.oauth2.jwt.JwsHeader;
import org.springframework.security.oauth2.jwt.JwtClaimsSet;
import org.springframework.security.oauth2.jwt.JwtEncoder;
import org.springframework.security.oauth2.jwt.JwtEncoderParameters;

/** Issues the access + refresh token pair. Every token gets a unique id ({@code jti}). */
public class TokenService {

    private final JwtEncoder encoder;
    private final AuthProperties auth;
    private final Clock clock;

    public TokenService(JwtEncoder encoder, AuthProperties auth, Clock clock) {
        this.encoder = encoder;
        this.auth = auth;
        this.clock = clock;
    }

    public TokenPair issue(UUID userId, String username) {
        Instant now = Instant.now(clock);
        return new TokenPair(
                encode(userId, username, JwtConfig.ACCESS, now, auth.accessTokenTtl()),
                encode(userId, username, JwtConfig.REFRESH, now, auth.refreshTokenTtl()),
                "Bearer",
                auth.accessTokenTtl().toSeconds());
    }

    private String encode(UUID userId, String username, String type, Instant now, Duration ttl) {
        JwtClaimsSet claims = JwtClaimsSet.builder()
                .issuer(auth.issuer())
                .subject(userId.toString())
                .claim("preferred_username", username)
                .claim(JwtConfig.TYPE_CLAIM, type)
                .id(UUID.randomUUID().toString())
                .issuedAt(now)
                .expiresAt(now.plus(ttl))
                .build();
        JwsHeader header = JwsHeader.with(MacAlgorithm.HS256).build();
        return encoder.encode(JwtEncoderParameters.from(header, claims)).getTokenValue();
    }

    /** @param expiresIn access token lifetime in seconds (OAuth2 convention). */
    public record TokenPair(String accessToken, String refreshToken, String tokenType, long expiresIn) {
    }
}
