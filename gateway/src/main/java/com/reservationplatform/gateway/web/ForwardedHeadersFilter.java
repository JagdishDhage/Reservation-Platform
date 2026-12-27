package com.reservationplatform.gateway.web;

import java.io.IOException;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.web.filter.OncePerRequestFilter;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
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
 *   <li>{@code traceparent} (W3C Trace Context): the client's copy is removed from the forwarded
 *       request. Phase 6: OpenTelemetry already read it (the gateway's server span continues the
 *       caller's trace, or starts a new one), and the gateway's observed HTTP client writes a fresh
 *       {@code traceparent} pointing at the gateway's own span. Forwarding the client's header too
 *       would give the service two parents to choose from.</li>
 * </ul>
 * The response gets the gateway span's {@code traceparent}, so a caller (or a demo script) learns
 * the trace id to look up in Grafana.
 */
public class ForwardedHeadersFilter extends OncePerRequestFilter {

    public static final String USER_ID = "X-User-Id";
    public static final String TRACEPARENT = "traceparent";

    private final Tracer tracer;

    public ForwardedHeadersFilter(Tracer tracer) {
        this.tracer = tracer;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        Map<String, String> overrides = new LinkedHashMap<>();
        Authentication auth = SecurityContextHolder.getContext().getAuthentication();
        overrides.put(USER_ID, auth instanceof JwtAuthenticationToken jwt ? jwt.getName() : null);
        overrides.put(TRACEPARENT, null);
        Span span = tracer.currentSpan();
        if (span != null && !span.isNoop()) {
            TraceContext context = span.context();
            response.setHeader(TRACEPARENT, "00-" + context.traceId() + "-" + context.spanId()
                    + (Boolean.TRUE.equals(context.sampled()) ? "-01" : "-00"));
        }
        chain.doFilter(new HeaderOverridingRequest(request, overrides), response);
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
