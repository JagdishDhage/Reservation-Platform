# Phase 6: Observability (failure mode 9)

---

Read `CLAUDE.md` and failure mode 9. Do ONLY Phase 6.

**Goal:** one trace follows a reservation through all 5 services (HTTP and Kafka), and a slow hop can be found fast.

**Tasks**
1. OpenTelemetry (Micrometer tracing bridge or the Java agent; choose the simpler one and write an ADR) exporting to the `grafana/otel-lgtm` container. Propagate `traceparent` through HTTP AND Kafka headers, including through the outbox (store it in the outbox row and restore it when publishing).
2. Structured logs with `traceId` and `reservationId` on every line.
3. Metrics: request rate/latency per service, outbox lag, consumer lag, DLQ depth, circuit breaker state, Redis hit ratio, reservations by terminal status.
4. One provisioned Grafana dashboard JSON committed in `infra/grafana/` (saga overview) and one for resilience.
5. **Tracing drill:** inject 2 s latency into payment-service. Using only Grafana, find the slow span. Write the steps and the time it took in `docs/results/tracing-drill.md`, with screenshots (the owner will capture them).
6. `make demo-tracing-drill` triggers the latency and prints where to look.

**Do not:** add alerting stacks or paid tooling.

**Definition of Done:** per `CLAUDE.md`. `docs/phase-6-notes.md` explains traces vs metrics vs logs with one example from this repo for each.
