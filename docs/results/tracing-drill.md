# Tracing drill (failure mode 9)

Goal (`docs/03-failure-modes.md`): one trace id follows HTTP and Kafka hops across all 5 services.
Inject 2 s of latency into payment-service, then find the slow span **using only Grafana**, in
under 60 seconds.

There are two parts:

1. **Automated check** (done, numbers below). `make demo-tracing-drill` sends reservations through
   the gateway, then reads each trace from Tempo and computes which span is slow. It proves the
   traces are complete and that the data points at the right place.
2. **Human drill** (the owner's run, to fill in). A person follows the steps below in the Grafana
   UI with a stopwatch.

## 1. Automated check (`make demo-tracing-drill`, 2026-12-27)

5 reservations, one per second, through the gateway. Same script without latency for comparison
(`make demo-tracing-drill-reset`, then `k6 run -e LABEL=baseline -e OUT=loadtest/results/tracing-drill-baseline.md loadtest/tracing-drill.js`).
Full tables with trace ids: `loadtest/results/tracing-drill.md` and `tracing-drill-baseline.md`.

| | Baseline (LATENCY_MS=0) | Payment LATENCY_MS=2000 |
|---|---|---|
| Reservations confirmed | 5 of 5 | 5 of 5 |
| Spans per trace / services per trace | 42 / 5 (all 5 traces) | 42 / 5 (all 5 traces) |
| Saga decided after (gateway start to final status), range | 292-440 ms | 2376-6279 ms |
| Slowest span by self time | varies: largest 37 ms (`payment.events send`) | `payment-service / payment.provider.charge`, 2001 ms, in 5 of 5 traces |

How to read it:
- **42 spans, 5 services, one trace id**: the gateway, reservation-service, inventory-service
  (HTTP pre-check, then Kafka), payment-service and notification-service are all in one trace.
  This includes the 5 hops through an outbox (`outbox publish` spans: 3 in reservation-service, 1 in
  inventory-service, 1 in payment-service), which would each start a new trace without
  ADR 0009's traceparent-in-the-outbox.
- **Self time** = a span's duration minus the time its child spans cover. A parent span such as
  `reservation.events process` in payment-service (about 2 s too) is long only because its child is; the span that is
  slow by itself is the provider call.
- **Decided after grows by about 1 s per reservation** (2376, 3313, 4280, 5277, 6279 ms). One
  reservation arrives every second, but each payment takes 2 s, and payment-service handles its
  records one at a time. So each reservation waits for the ones before it: a queue that grows
  by 1 s per second. In the later traces this shows as a gap before payment-service's
  `reservation.events process` span starts.

## 2. Human drill: steps

Start with `make demo-tracing-drill` (payment-service stays slow until
`make demo-tracing-drill-reset`). Start the stopwatch when Grafana is open on the home page.

1. **Dashboards > Reservation Platform > Reservation Platform: saga overview**
   (http://localhost:3000/d/rp-saga-overview).
2. Look at row 1, "p99 latency, by service". It tells you no service is slow over HTTP: the
   reservation call returns 202 at once, and the slow part happens later, in the background.
3. Scroll to the row **"Payment provider"**. The panel "Payment provider call p99" shows about
   2000 ms. The metric says THAT payment is slow.
4. The table next to it, **"Slowest payment.provider.charge spans"**, lists traces. Click a
   Trace ID.
5. The trace opens. The long bar is `payment-service` / `payment.provider.charge` (about 2 s),
   under `reservation.events process`. That is the slow span. **Stop the stopwatch.**

A harder variant, without the payment row: Explore > Tempo > Search, filter
`service.name = payment-service`, sort by duration, open the slowest trace.

## 3. Human drill: result (owner fills in)

| Run | Date | Who | Time to find the slow span | Under 60 s? | Path taken |
|---|---|---|---|---|---|
| 1 | NOT RUN | | NOT RUN | | |

Screenshots (owner captures, put the files in `docs/results/img/`):
- `tracing-drill-dashboard.png`: the saga overview with the payment row. NOT CAPTURED
- `tracing-drill-trace.png`: the trace view with the `payment.provider.charge` bar. NOT CAPTURED
