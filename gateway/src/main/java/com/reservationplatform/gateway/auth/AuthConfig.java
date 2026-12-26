package com.reservationplatform.gateway.auth;

import java.time.Clock;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpMethod;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.oauth2.jwt.JwtEncoder;
import org.springframework.security.web.SecurityFilterChain;

@Configuration
public class AuthConfig {

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    TokenService tokenService(JwtEncoder encoder, AuthProperties auth, Clock clock) {
        return new TokenService(encoder, auth, clock);
    }

    @Bean
    RefreshTokenDenylist refreshTokenDenylist(StringRedisTemplate redis, Clock clock) {
        return new RefreshTokenDenylist(redis, clock);
    }

    /**
     * Everything needs a valid ACCESS token, except getting tokens and the health check.
     * Stateless: no session, no cookies, so no CSRF to defend against.
     */
    @Bean
    SecurityFilterChain security(HttpSecurity http) throws Exception {
        return http
                .authorizeHttpRequests(requests -> requests
                        .requestMatchers(HttpMethod.POST, "/auth/login", "/auth/refresh", "/auth/logout").permitAll()
                        .requestMatchers("/actuator/health/**", "/actuator/health").permitAll()
                        // Operator-only (replays a failed saga compensation): never from outside.
                        .requestMatchers("/reservations/*/compensation/**").denyAll()
                        .anyRequest().authenticated())
                .oauth2ResourceServer(oauth -> oauth.jwt(Customizer.withDefaults()))
                .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .csrf(csrf -> csrf.disable())
                .build();
    }
}
