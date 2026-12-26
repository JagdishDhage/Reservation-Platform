package com.reservationplatform.gateway.auth;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.reservationplatform.gateway.auth.TokenService.TokenPair;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;

/**
 * Demo login, token refresh with rotation, and logout. Rotation: every refresh revokes the
 * refresh token it used and returns a new pair, so a stolen refresh token works at most once,
 * and its second use (by the thief or the real user) is refused.
 */
@RestController
@RequestMapping("/auth")
public class AuthController {

    private final AuthProperties auth;
    private final TokenService tokens;
    private final RefreshTokenDenylist denylist;
    private final JwtDecoder refreshDecoder;

    public AuthController(AuthProperties auth, TokenService tokens, RefreshTokenDenylist denylist,
                          @Qualifier("refreshTokenDecoder") JwtDecoder refreshDecoder) {
        this.auth = auth;
        this.tokens = tokens;
        this.denylist = denylist;
        this.refreshDecoder = refreshDecoder;
    }

    public record LoginRequest(@NotBlank String username, @NotBlank String password) {
    }

    public record RefreshRequest(@NotBlank String refreshToken) {
    }

    @PostMapping("/login")
    public TokenPair login(@Valid @RequestBody LoginRequest request) {
        AuthProperties.DemoUser user = auth.demoUsers().stream()
                .filter(u -> u.username().equals(request.username()) && sameSecret(u.password(), request.password()))
                .findFirst()
                .orElseThrow(BadCredentialsException::new);
        return tokens.issue(user.userId(), user.username());
    }

    @PostMapping("/refresh")
    public TokenPair refresh(@Valid @RequestBody RefreshRequest request) {
        Jwt refresh = refreshDecoder.decode(request.refreshToken());
        if (!denylist.revokeOnce(refresh.getId(), refresh.getExpiresAt())) {
            throw new RevokedTokenException();
        }
        return tokens.issue(UUID.fromString(refresh.getSubject()), refresh.getClaimAsString("preferred_username"));
    }

    @PostMapping("/logout")
    public ResponseEntity<Void> logout(@Valid @RequestBody RefreshRequest request) {
        Jwt refresh = refreshDecoder.decode(request.refreshToken());
        denylist.revokeOnce(refresh.getId(), refresh.getExpiresAt()); // already revoked is fine too
        return ResponseEntity.noContent().build();
    }

    /** Constant-time comparison, so response time does not leak how much of a password matched. */
    private static boolean sameSecret(String expected, String given) {
        return MessageDigest.isEqual(expected.getBytes(StandardCharsets.UTF_8), given.getBytes(StandardCharsets.UTF_8));
    }

    static class BadCredentialsException extends RuntimeException {
    }

    static class RevokedTokenException extends RuntimeException {
    }

    @ExceptionHandler(BadCredentialsException.class)
    ProblemDetail badCredentials() {
        return ProblemDetail.forStatusAndDetail(HttpStatus.UNAUTHORIZED, "Unknown user or wrong password");
    }

    @ExceptionHandler({JwtException.class, RevokedTokenException.class})
    ProblemDetail invalidRefreshToken() {
        return ProblemDetail.forStatusAndDetail(HttpStatus.UNAUTHORIZED, "Refresh token is invalid, expired or revoked");
    }

    /** The denylist is unreachable: refuse rather than risk accepting a revoked token (fail closed). */
    @ExceptionHandler(DataAccessException.class)
    ProblemDetail denylistUnavailable() {
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE,
                "Token revocation store unavailable; try again shortly. Your access token still works.");
    }
}
