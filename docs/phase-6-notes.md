# Phase 6 notes: observability and the tracing drill (failure mode 9)

## What was built

1. All 5 services send traces and metrics to Grafana LGTM over OpenTelemetry (Micrometer bridge, ADR 0009). One reservation is one trace: 42 spans across 5 services, HTTP and Kafka hops included.
2. The outbox carries the trace: the writer stores the current `traceparent` in the event, the publisher makes it the parent again before sending.
3. notification-service now consumes `ReservationConfirmed` / `ReservationCancelled` and "sends an email" (a log line), idempotently, so the trace reaches the 5th service.
4. Every log line has `traceId`, `spanId` and `reservationId` (JSON in docker-compose); new metrics: Redis hit ratio, reservations by status, payment provider latency; Kafka consumer lag comes from the Kafka client.
5. Two provisioned dashboards (saga overview, resilience) and `make demo-tracing-drill`, which slows payment by 2 s and finds the slow span from Tempo's data.

Words used below:
- **Span**: one timed piece of work (an HTTP call, handling one Kafka record), with a start, an end, a name and a parent.
- **Trace**: all the spans of one request, linked by parent ids and sharing one **trace id**.
- **traceparent**: the W3C header that carries the trace id and the parent span id from one service to the next: `00-<trace id>-<span id>-<flags>`.
- **OpenTelemetry (OTel)**: the open standard (and SDK) for traces, metrics and logs. **OTLP** is its wire protocol.
- **Observation**: Spring's (Micrometer's) way to instrument code once and get both a span and a timer metric.
- **MDC**: a per-thread map of values that the logger adds to every line written on that thread.
- **LGTM**: one container with Grafana (UI), Loki (logs), Tempo (traces) and Prometheus (metrics).

```mermaid
flowchart LR
    C[client] -->|HTTP| G[gateway]
    G -->|HTTP + traceparent| R[reservation-service]
    R -->|HTTP + traceparent<br/>availability pre-check| I[inventory-service]
    R -->|outbox row keeps traceparent| RO[(outbox)]
    RO -->|publisher: span child of stored traceparent<br/>Kafka header traceparent| K{{reservation.events}}
    K --> I
    K --> P[payment-service<br/>span payment.provider.charge]
    K --> N[notification-service]
    I -->|outbox, header| KI{{inventory.events}} --> R
    P -->|outbox, header| KP{{payment.events}} --> R
    G & R & I & P & N -.->|OTLP: traces + metrics| L[(grafana/otel-lgtm<br/>Tempo, Prometheus, Grafana)]
```

## Results (real runs, details in `docs/results/results.md` and `docs/results/tracing-drill.md`)

| | Baseline | Payment +2 s |
|---|---|---|
| Spans / services in one reservation's trace | 42 / 5 | 42 / 5 |
| Saga decided after (gateway start to final status) | 292-440 ms | 2376-6279 ms |
| Slowest span by self time | at most 37 ms | `payment.provider.charge`, 2001 ms, 5 of 5 traces |
| A person finds the slow span using only Grafana | n/a | NOT RUN (owner, `docs/results/tracing-drill.md`) |

## Traces vs metrics vs logs, with one example each from this repo

| | Answers | Example in this repo | Cost |
|---|---|---|---|
| **Metrics** | "Is something wrong, and how much?" Numbers over time, cheap, aggregated. | `payment_provider_charge` p99 jumps to about 2000 ms on the saga overview dashboard. It says payment is slow, not which request or why. | Tiny: a few numbers per series every 10 s, whatever the traffic. |
| **Traces** | "Where did this one request spend its time?" | Trace `36d94c23...`: 42 spans; the long bar is `payment-service / payment.provider.charge` (2001 ms), under `reservation.events process`. | One record per span per request; this is why production samples. |
| **Logs** | "What exactly happened, with details?" | `{"message":"Email sent to user ...: reservation ... is CONFIRMED","traceId":"...","reservationId":"..."}` from notification-service. Grep the trace id from the trace to get every line of that request, in every service. | One line per event; the most detail and the most volume. |

The usual path: a **metric** shows that something is wrong, a **trace** shows where, the **logs**
of that trace show why. The trace id is what joins the three.

## Why each non-obvious decision, and what breaks without it

**The traceparent is stored in the outbox row and restored by the publisher** (`OutboxWriter`,
`OutboxPublisher`, `common/.../tracing/`). The request that wrote the row is over long before the
publisher runs on its scheduler thread, so there is no span to continue. Without this, the
Kafka record gets a brand-new trace id: the drill would show the gateway and reservation-service
in one trace, and payment's slow span in another, unrelated one. You would have to guess which
payment trace belongs to which reservation. `TracePropagationTest` sends a record with a known
trace id and checks that the answer (published through the outbox) has the same trace id, in its
Kafka header and in its envelope.

**Kafka observation is turned on** (`spring.kafka.template/listener.observation-enabled`). The
template writes the `traceparent` header; the listener reads it and runs the handler inside a
child span. Without it, Kafka hops have no trace context at all: every consumer starts a new trace.

**`RestClient.Builder` from Spring, never `RestClient.builder()`.** Spring's builder has the
observation that writes `traceparent` on outgoing calls. The static one does not; the inventory
pre-check would start a new trace. Boot 4 moved this builder to `spring-boot-starter-restclient`:
without that dependency reservation-service did not start (found on the stack, fixed).

**The gateway removes the client's `traceparent` from the forwarded request.** OTel already read
it (the gateway's span continues the caller's trace), and the gateway's own client writes a new
header pointing at the gateway's span. Forwarding both would give reservation-service two
`traceparent` headers. `AuthFlowTest` checks: exactly one header, same trace id as the caller,
different parent span. The response carries the gateway's `traceparent` so a caller learns the
trace id (the drill script reads it).

**A custom span around the provider call** (`payment.provider.charge`, an Observation in
`FakePaymentProvider`). Without it the 2 s would be inside `reservation.events process`, which
also covers the database work. With it, the slow part has its own bar and its own timer metric.

**Slowest span = largest self time, not longest duration.** The gateway span of a slow request is
long too, because everything is inside it. Self time (duration minus the time covered by child
spans) points at the span that is slow by itself. That is how the drill script ranks spans.

**`reservationId` in the MDC, in a try-with-resources block.** Listeners, the outbox publisher and
the reservation creator put it in; closing the block removes it. Without the removal, a pooled
thread would print the previous reservation's id on unrelated lines: a log that lies.

**Reservations by status are counted in Postgres** (`ReservationStatusMetrics`, every 10 s). An
in-memory counter resets on restart and differs per replica; the table is the source of truth
(CLAUDE.md rule 1). The count runs on a schedule, so a metrics push never waits on the database.

**notification-service declares `reservation.events` itself (3 partitions).** Found on the
stack: notification started before reservation-service, so its consumer made the broker
auto-create the topic with 1 partition. It then read only partition 0 and missed most events,
so the trace showed 4 services. Every user of a topic now declares it with the same settings.

**Redis hit ratio counts only the first lookup of each request.** Readers waiting for another
thread's rebuild re-check Redis many times (`peek`); counting those would make a stampede look
like a very low hit ratio.

**Histograms switched on for `http.server.requests`, `http.client.requests` and
`payment.provider.charge`.** Without them Prometheus gets only count and sum, and Grafana cannot
compute a p99 (`histogram_quantile` needs the buckets). Seen on the stack: the provider panel was
empty until this was set.

## Known limits (honest list)

- **The human drill is not done yet**: time and screenshots are the owner's to record (rule 8).
- **No logs in Grafana.** Logs are JSON on stdout (`docker compose logs`), not in Loki (ADR 0009).
- **100% sampling.** Fine for a demo, too expensive at real traffic.
- **Tests run without tracing**, except the two tests about propagation. In Boot 4,
  `management.tracing.export.enabled=false` turns off span creation, not only export.
- **Metrics after a restart:** each restart is a new series (new instance id). Panels sum across
  them, which is right for rates; just after a config change, a mix of old and new series can show
  odd values for a few minutes (seen once with the provider histogram).
- **The notification "email" is logged inside the transaction**: a rollback after the log line
  would log an email that was not recorded. A real sender would run after commit with an
  idempotency key, like the payment provider.
- **Dashboard queries depend on Spring's metric names** (for example `http_server_requests_*`).
  They were read from the running stack, not guessed.

## Commands

```
make up                      # start everything (Grafana: http://localhost:3000, no login)
make demo-tracing-drill      # payment +2 s, 5 reservations, prints the slow span and where to look
make demo-tracing-drill-reset   # payment back to normal speed
make test                    # all tests (Testcontainers), including the propagation tests
docker compose -f infra/docker-compose.yml logs notification-service   # JSON lines with traceId, reservationId
```

How to read `make demo-tracing-drill`:
- The table has one row per reservation. **Spans / Services** should be 42 / 5: the trace went
  through every service. Fewer services means a hop lost its trace context.
- **Slowest span** should be `payment-service / payment.provider.charge` with a self time of about
  2000 ms. **Decided after** grows by about 1 s per row: the payment queue (see results).
- Under the table: the steps to do the same by hand in Grafana, and a direct link to one trace.

Dashboards (Grafana > Dashboards > Reservation Platform):
- **Saga overview**: requests per second, p99 and 5xx per service; reservations by status and
  how many are still in flight; outbox lag and pending rows; consumer lag; payment provider p99
  with a table of the slowest provider spans (click a trace id to open the trace).
- **Resilience**: circuit breaker state, failure and slow-call rates, refused calls, fallbacks by
  reason, bulkhead; DLQ depth, retries and parked messages; Redis hit ratio and Postgres reads
  behind the slot cache.

## Interview questions

1. **How does one trace id get from an HTTP request through Kafka, across 5 services?**
   The W3C `traceparent` header. Spring observes HTTP server and client calls and Kafka send and
   receive: each incoming request or record continues the trace in the header, each outgoing one
   writes a header pointing at the current span. The outbox is the one place where we had to
   add code (next question).

2. **Why does the outbox break tracing, and how did you fix it?**
   The event is published later, by another thread, after the request's span has ended, so there
   is nothing to continue. We store the `traceparent` in the outbox row (inside the event
   envelope) when the row is written, and the publisher sends each row inside a new span whose
   parent is that stored value. A test checks that the answer on Kafka has the caller's trace id.

3. **Metrics, traces or logs: which one finds a slow dependency?**
   Metrics tell you that something is slow (provider p99 about 2 s). A trace tells you where:
   the `payment.provider.charge` span of 2 s inside payment-service. Logs of that trace id tell
   you the details. Metrics are cheap and always on; traces cost one record per span, so
   production samples them.

4. **Why the Micrometer bridge and not the OpenTelemetry Java agent?**
   It works inside Testcontainers tests without a JVM flag, adds nothing to the image, and Spring
   already instruments what we use (HTTP, Kafka, Redis). The outbox needed our own code with
   either option. The agent would add JDBC spans, which the drill does not need.

5. **With 2 s injected, why did the fifth reservation take 6.3 s, not 2 s?**
   Queueing. Reservations arrived every second, but payment-service handles one record at a time
   and each took 2 s, so each new one waited for the ones before it: the wait grew by about 1 s
   per reservation (2.4, 3.3, 4.3, 5.3, 6.3 s). The trace shows the gap before payment starts
   handling the record. Fixes would be more partitions with more consumer threads, or a provider
   call that does not hold the consumer, plus a timeout on the provider.
