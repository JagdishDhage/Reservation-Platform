# CLAUDE.md: Reservation Platform

Claude Code reads this file at the start of every session. Follow it strictly.

## What this project is

A tournament-slot reservation and payment platform split into 5 microservices. It exists to **demonstrate and measure distributed-systems failure modes** (see `docs/03-failure-modes.md`). It is a learning and portfolio project. The domain mirrors robotics-tournament registration: a slot has limited capacity, users reserve a slot, pay an entry fee, and get notified.

The owner is a Java/Spring Boot developer who will **read and defend** this code in interviews. So: clear code over clever code, small classes, meaningful names, comments that explain WHY.

## Stack

- Java 25 and Spring Boot 4.1 (same as the owner's other project). If a library has no Boot 4 support yet, pin Boot 3.5.x for the whole repo, state it in `docs/adr/`, and move on.
- Maven multi-module monorepo. Services: `gateway`, `inventory-service`, `reservation-service`, `payment-service`, `notification-service`. Shared: `common` (event envelope, idempotency and outbox helpers only; no business logic).
- PostgreSQL 16, **one database per service** (separate containers or separate logical DBs with separate users; never cross-service SQL).
- Redpanda (Kafka API compatible, single node). Spring Kafka.
- Redis 7 (OSS). Lettuce. Bucket4j for rate limiting.
- Flyway for migrations. Resilience4j. Micrometer + OpenTelemetry. Grafana LGTM (docker image `grafana/otel-lgtm`).
- Tests: JUnit 5, Testcontainers (real Postgres, real Redpanda, real Redis). **No H2, no mocked databases.**
- Load tests: k6. CI: GitHub Actions.

## Repo layout

```
/common  /gateway  /inventory-service  /reservation-service  /payment-service  /notification-service
/infra   docker-compose.yml, k3d + k8s manifests, grafana dashboards
/loadtest  k6 scripts + results/ (committed CSV or markdown tables)
/docs    architecture, why, failure modes, ADRs, phase notes, results
/prompts phase prompts (do not edit)
Makefile  up, down, test, demo-<name>, load-<name>
```

## Hard rules

1. **Postgres is the source of truth.** Redis is never authoritative for money, capacity or reservation state. Redis may speed things up or protect; losing Redis must never corrupt data. Test this.
2. **No dual writes.** Never "save to DB then send to Kafka" in one method. Use the transactional outbox.
3. **Every consumer is idempotent.** Dedupe on `eventId` using a `processed_message` table written in the SAME transaction as the business effect.
4. **Every event uses the envelope** `{eventId(uuid), type, aggregateId, occurredAt, schemaVersion, traceparent, payload}`. Topic key = `reservationId` (ordering per reservation).
5. **Capacity changes use one conditional SQL statement**, e.g. `UPDATE slot SET available = available - 1 WHERE id = ? AND available > 0`, and check rows affected. No read-then-write, no app-level locks as the source of truth.
6. **Naive-first for each failure mode.** Implement the naive/broken behavior behind a flag (`demo.naive.<mode>=true`), prove it breaks with a test and a k6 run, then implement the fix and prove it holds. Both stay in the repo.
7. **Every failure mode ships with:** an automated test, a `make demo-<name>` target that prints a human-readable before/after, and a row in `docs/results/results.md` with real measured numbers.
8. **Never invent numbers.** Results come only from runs. If a run was not done, write `NOT RUN`.
9. **Small commits, one phase per session.** Do not start the next phase. Stop at the phase's Definition of Done.
10. **Do not add** extra services, a frontend, service mesh, Debezium, Avro/schema registry, or Kubernetes operators. Out of scope.

## Teaching rule (important)

The owner has limited time and must understand everything. At the end of each phase, write `docs/phase-N-notes.md` with:
- What was built (5 lines max), and a Mermaid diagram of the flow.
- **Why** each non-obvious decision was made, and what breaks if it is removed.
- The exact commands to run the demo, and how to read its output.
- 5 interview-style questions with short answers.
Use plain language. No jargon without a one-line definition.

## State machines and contracts

Reservation status: `PENDING -> SLOT_HELD -> CONFIRMED`; failures: `REJECTED_NO_SLOT`, `PAYMENT_FAILED -> CANCELLED`, `COMPENSATION_FAILED`, `EXPIRED`.

Events: `ReservationRequested`, `SlotHeld`, `SlotRejected`, `PaymentRequested`, `PaymentSucceeded`, `PaymentFailed`, `ReservationConfirmed`, `ReservationCancelled`, `SlotReleased`. Topics: `reservation.events`, `inventory.events`, `payment.events`, each with a `<topic>.dlq` and `<topic>.retry` companion.

Saga style: **orchestrated by reservation-service** (it owns the state machine and decides the next command). Full detail in `docs/01-architecture.md`.

## Definition of done (every phase)

- `make test` green, including Testcontainers tests, run twice in a row (no flakes).
- The phase's demo target runs and prints before/after.
- `docs/phase-N-notes.md` written. CI green.
- No TODOs left in code for work that belongs to this phase.
