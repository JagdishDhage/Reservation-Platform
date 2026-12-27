package com.reservationplatform.common.tracing;

import java.util.function.Supplier;

/**
 * Carries a trace across the outbox (Phase 6). The business transaction runs inside a span (an
 * HTTP request or a Kafka listener); the outbox publisher runs later, on its own scheduler thread,
 * where that span is long gone. So the writer stores the span's W3C {@code traceparent} in the
 * envelope, and the publisher makes it the parent again before sending. Without this, every hop
 * through the outbox would start a new, unrelated trace.
 */
public interface TraceContext {

    /** The current span as a W3C traceparent ({@code 00-<trace id>-<span id>-<flags>}), or null. */
    String currentTraceparent();

    /** Runs {@code work} inside a new span whose parent is {@code traceparent} (or directly, if null). */
    <T> T callAsChildOf(String traceparent, String spanName, Supplier<T> work);

    /** For code and tests without tracing. */
    static TraceContext none() {
        return new TraceContext() {
            @Override
            public String currentTraceparent() {
                return null;
            }

            @Override
            public <T> T callAsChildOf(String traceparent, String spanName, Supplier<T> work) {
                return work.get();
            }
        };
    }
}
