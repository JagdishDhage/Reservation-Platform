package com.reservationplatform.gateway.ratelimit;

import java.io.IOException;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.web.filter.OncePerRequestFilter;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

/**
 * Runs after Spring Security, so a valid token's user is known. Every request spends a token from
 * its IP bucket; a logged-in request also spends one from its user bucket. If either is empty: 429
 * with {@code Retry-After} (seconds), the standard hint for when to try again.
 *
 * <p>The IP is the TCP peer address. The gateway is the edge here; behind a load balancer you would
 * take the client address from the balancer's X-Forwarded-For instead (and only from it, since
 * clients can forge that header).
 */
public class RateLimitFilter extends OncePerRequestFilter {

    private final RateLimiter limiter;
    private final RateLimitProperties limits;

    public RateLimitFilter(RateLimiter limiter, RateLimitProperties limits) {
        this.limiter = limiter;
        this.limits = limits;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return request.getRequestURI().startsWith("/actuator/");
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        RateLimiter.Decision ip = limiter.tryConsume("rl:ip:" + request.getRemoteAddr(), limits.perIp());
        if (!ip.allowed()) {
            refuse(response, ip, "per-IP");
            return;
        }
        Authentication auth = SecurityContextHolder.getContext().getAuthentication();
        if (auth instanceof JwtAuthenticationToken jwt) {
            RateLimiter.Decision user = limiter.tryConsume("rl:user:" + jwt.getName(), limits.perUser());
            if (!user.allowed()) {
                refuse(response, user, "per-user");
                return;
            }
        }
        chain.doFilter(request, response);
    }

    private static void refuse(HttpServletResponse response, RateLimiter.Decision decision, String which)
            throws IOException {
        long seconds = Math.max(1, (decision.retryAfter().toMillis() + 999) / 1000);
        response.setStatus(HttpStatus.TOO_MANY_REQUESTS.value());
        response.setHeader("Retry-After", String.valueOf(seconds));
        response.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        response.getWriter().write("{\"status\":429,\"title\":\"Too Many Requests\",\"detail\":\""
                + which + " rate limit reached; retry after " + seconds + " s\"}");
    }
}
