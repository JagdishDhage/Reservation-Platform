package com.reservationplatform.gateway.web;

import java.io.IOException;
import java.security.SecureRandom;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.web.filter.OncePerRequestFilter;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;

/**
 * Sets the headers the services rely on, before the request is forwarded:
 * <ul>
 *   <li>{@code X-User-Id}: the user id from the verified token. Any {@code X-User-Id} sent by the
 *       client is removed first, otherwise anyone could claim to be anyone.</li>
 *   <li>{@code traceparent} (W3C Trace Context): kept if the client sent one, else a new trace is
 *       started here, so one id follows the request through every service and event. Phase 6
 *       replaces this with OpenTelemetry, which reads and writes the same header.</li>
 * </ul>
 */
public class ForwardedHeadersFilter extends OncePerRequestFilter {

    public static final String USER_ID = "X-User-Id";
    public static final String TRACEPARENT = "traceparent";
    private static final SecureRandom RANDOM = new SecureRandom();

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        Map<String, String> overrides = new LinkedHashMap<>();
        Authentication auth = SecurityContextHolder.getContext().getAuthentication();
        overrides.put(USER_ID, auth instanceof JwtAuthenticationToken jwt ? jwt.getName() : null);
        String traceparent = request.getHeader(TRACEPARENT);
        overrides.put(TRACEPARENT, traceparent != null ? traceparent : newTraceparent());
        response.setHeader(TRACEPARENT, overrides.get(TRACEPARENT));
        chain.doFilter(new HeaderOverridingRequest(request, overrides), response);
    }

    /** version 00, random 16-byte trace id, random 8-byte span id, flags 01 (sampled). */
    static String newTraceparent() {
        byte[] traceId = new byte[16];
        byte[] spanId = new byte[8];
        RANDOM.nextBytes(traceId);
        RANDOM.nextBytes(spanId);
        return "00-" + HexFormat.of().formatHex(traceId) + "-" + HexFormat.of().formatHex(spanId) + "-01";
    }

    /** A null value removes the header; any other value replaces it. */
    private static final class HeaderOverridingRequest extends HttpServletRequestWrapper {

        private final Map<String, String> overrides;

        HeaderOverridingRequest(HttpServletRequest request, Map<String, String> overrides) {
            super(request);
            this.overrides = overrides;
        }

        @Override
        public String getHeader(String name) {
            String key = overriddenName(name);
            return key != null ? overrides.get(key) : super.getHeader(name);
        }

        @Override
        public Enumeration<String> getHeaders(String name) {
            String key = overriddenName(name);
            if (key == null) {
                return super.getHeaders(name);
            }
            String value = overrides.get(key);
            return Collections.enumeration(value == null ? List.of() : List.of(value));
        }

        @Override
        public Enumeration<String> getHeaderNames() {
            List<String> names = Collections.list(super.getHeaderNames()).stream()
                    .filter(name -> overriddenName(name) == null)
                    .collect(java.util.stream.Collectors.toCollection(java.util.ArrayList::new));
            overrides.forEach((name, value) -> {
                if (value != null) {
                    names.add(name);
                }
            });
            return Collections.enumeration(names);
        }

        private String overriddenName(String name) {
            return overrides.keySet().stream().filter(key -> key.equalsIgnoreCase(name)).findFirst().orElse(null);
        }
    }
}
