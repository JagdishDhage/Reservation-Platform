# ADR 0009: Tracing with Micrometer's OpenTelemetry bridge, and the trace carried through the outbox

- Status: Accepted
- Date: 2026-12-27
- Phase: 6 (failure mode 9)

## Context

Phase 6 needs one trace id to follow a reservation across all 5 services: HTTP from the client to
the gateway, then to reservation-service, then to inventory-service (the availability pre-check),
and Kafka for every saga step after that. The traces, metrics and logs go to the
`grafana/otel-lgtm` container: one image with Grafana, Tempo (traces), Prometheus (metrics), Loki
(logs) and an OpenTelemetry Collector that receives OTLP.

There are two common ways to get OpenTelemetry into a Spring Boot service:

1. **The OpenTelemetry Java agent.** A jar added with `-javaagent:` that rewrites classes at
   startup and instruments many libraries automatically.
2. **Micrometer Tracing with the OpenTelemetry bridge.** Spring's own instrumentation
   ("observations") creates the spans; the bridge turns them into OpenTelemetry spans and sends
   them over OTLP. Spring Boot 4 packages this as `spring-boot-starter-opentelemetry`.

One hop is not covered by either: **the outbox**. A business transaction writes an event row;
a scheduler thread publishes it later. When the publisher runs, the span that wrote the row is
long finished, so a plain `KafkaTemplate.send` would start a new, unrelated trace. The saga would
fall apart into one trace per hop.

## Decision

1. **Micrometer bridge (`spring-boot-starter-opentelemetry`) in all 5 services.** Spans for HTTP
   server and client calls, Kafka send and receive, and Redis come from Spring's observations.
   Turned on with `spring.kafka.template.observation-enabled` and
   `spring.kafka.listener.observation-enabled`. Traces go to `${OTLP_ENDPOINT}/v1/traces` and
   metrics to `${OTLP_ENDPOINT}/v1/metrics` (OTLP over HTTP, pushed every 10 s). Sampling is 100%.
2. **The outbox carries the trace.** `OutboxWriter` puts the current span's W3C `traceparent`
   into the event envelope, which is stored in the outbox row (`envelope->>'traceparent'`).
   `OutboxPublisher` reads it back and sends each row inside a new span (`outbox publish`) whose
   parent is that traceparent. The observed `KafkaTemplate` then writes the `traceparent` header,
   and the next service's listener continues the same trace. The code is in
   `common/.../tracing/` (`TraceContext`, `MicrometerTraceContext`).
3. **Services call each other with Spring's `RestClient.Builder`**, which is observed, never with
   `RestClient.builder()` (a static builder with no tracing). The gateway forwards no client
   `traceparent` header: its own observed client writes a new one that points at the gateway span.
4. **Custom span where the drill needs one:** `payment.provider.charge` around the fake
   provider call, so injected latency is one long bar in the trace.
5. **Logs: correlation fields in every line, not shipped to Loki.** `traceId`, `spanId` and
   `reservationId` are in the log context (MDC) and printed in every line. In docker-compose the
   console is JSON (`logstash` format). Logs are read with `docker compose logs`, not in Grafana.

## Why the bridge and not the agent

- **It works in tests unchanged.** Testcontainers tests start the app in the JVM that runs the
  test; an agent needs a JVM flag. `TracePropagationTest` and `AuthFlowTest` turn tracing on with
  `@AutoConfigureTracing` and check the headers.
- **Nothing extra in the image.** No agent jar, no `JAVA_TOOL_OPTIONS` change, no agent version
  to keep in step with the libraries.
- **Spring already instruments what we use.** HTTP server and client, Kafka and Redis all have
  observations, and the metrics (`http.server.requests`, Kafka client metrics) use the same
  Micrometer registry the earlier phases use.
- **The outbox needs our own code anyway.** The agent cannot know that a row written in one
  transaction is published later by another thread. With the bridge, the same small API
  (`Tracer`, `Propagator`) handles both.

## Consequences

- One trace from the gateway to all 5 services, measured: 42 spans, 5 services, for a confirmed
  reservation (`make demo-tracing-drill`, `loadtest/results/tracing-drill-baseline.md`).
- With 2 s injected into the payment provider, the slow span was `payment.provider.charge` in all
  5 traces, found automatically from Tempo's data. The human drill (find it in Grafana only) is
  timed by a person: `docs/results/tracing-drill.md`.
- **Tests turn tracing off by default** (Spring Boot does this in `@SpringBootTest`). Only the
  tests about tracing turn it on. Watch out: `management.tracing.export.enabled=false` stops spans
  being created at all, not only sent. Setting it in `TracePropagationTest` made the test fail.
- **100% sampling** is fine for a demo. In production you would sample (for example 10%) or keep
  only slow and failed traces (tail sampling in an OpenTelemetry Collector).
- **The traceparent is inside the envelope JSON, not a separate outbox column.** It is in the row,
  as the phase asks, and it travels with the event to every consumer. A column would only matter
  for querying the outbox by trace, which nothing does. Adding one later is a migration in 3
  services.
- **Spans created by Spring observations depend on Spring's names** (`http post /reservations`,
  `reservation.events process`). An upgrade can rename them; the dashboards search only for our
  own span name, `payment.provider.charge`.
- **No logs in Loki.** Shipping logs needs the OpenTelemetry logback appender (an alpha artifact)
  installed in each service. The drill needs traces, not logs, and the JSON lines already carry
  the trace id to grep for.

## Alternatives rejected

- **The OpenTelemetry Java agent.** Reasons above. It would cover more libraries (JDBC spans, for
  example), which this project does not need for the drill.
- **Copying Kafka headers by hand in each listener** instead of Kafka observation. More code, and
  easy to forget in one consumer, which breaks the trace silently.
- **A separate `traceparent` column in the outbox.** See Consequences.
- **An OpenTelemetry Collector between the services and LGTM.** The lgtm image already includes
  one. A separate one is useful for sampling and routing, which a demo does not need.
