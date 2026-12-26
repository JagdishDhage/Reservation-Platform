package com.reservationplatform.gateway.auth;

import java.nio.charset.StandardCharsets;

import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.jose.jws.MacAlgorithm;
import org.springframework.security.oauth2.jwt.JwtClaimValidator;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtEncoder;
import org.springframework.security.oauth2.jwt.JwtValidators;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.security.oauth2.jwt.NimbusJwtEncoder;

import com.nimbusds.jose.jwk.source.ImmutableSecret;

/**
 * Signs and checks tokens with one HMAC key (HS256). Symmetric is enough here: only the gateway
 * issues and checks tokens; the services behind it trust the gateway's X-User-Id header instead.
 *
 * <p>Two decoders, because access and refresh tokens must not be interchangeable: each one also
 * checks the {@code typ} claim. A stolen refresh token cannot call the API, and an access token
 * cannot be used to get new tokens.
 */
@Configuration
public class JwtConfig {

    public static final String TYPE_CLAIM = "typ";
    public static final String ACCESS = "access";
    public static final String REFRESH = "refresh";

    @Bean
    JwtEncoder jwtEncoder(AuthProperties auth) {
        return new NimbusJwtEncoder(new ImmutableSecret<>(key(auth)));
    }

    /** Used by Spring Security for every API call: valid signature, not expired, our issuer, an ACCESS token. */
    @Bean
    @Primary
    JwtDecoder accessTokenDecoder(AuthProperties auth) {
        return decoder(auth, ACCESS);
    }

    /** Used only by /auth/refresh and /auth/logout. */
    @Bean
    JwtDecoder refreshTokenDecoder(AuthProperties auth) {
        return decoder(auth, REFRESH);
    }

    private static NimbusJwtDecoder decoder(AuthProperties auth, String type) {
        NimbusJwtDecoder decoder = NimbusJwtDecoder.withSecretKey(key(auth)).macAlgorithm(MacAlgorithm.HS256).build();
        decoder.setJwtValidator(new DelegatingOAuth2TokenValidator<>(
                JwtValidators.createDefaultWithIssuer(auth.issuer()),
                new JwtClaimValidator<String>(TYPE_CLAIM, type::equals)));
        return decoder;
    }

    private static SecretKey key(AuthProperties auth) {
        byte[] bytes = auth.secret().getBytes(StandardCharsets.UTF_8);
        if (bytes.length < 32) {
            throw new IllegalStateException("auth.secret must be at least 32 bytes for HS256");
        }
        return new SecretKeySpec(bytes, "HmacSHA256");
    }
}
