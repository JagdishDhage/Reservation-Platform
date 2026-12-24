# Phase 0: Skeleton, infra, CI (about 1 day)

Paste this into Claude Code. `CLAUDE.md` is already loaded.

---

Read `CLAUDE.md` and `docs/01-architecture.md`. Do ONLY Phase 0.

**Goal:** a monorepo where every service boots, talks to its own Postgres, and CI is green. No business logic yet.

**Tasks**
1. Maven multi-module build: `common`, `gateway`, `inventory-service`, `reservation-service`, `payment-service`, `notification-service`. Each service exposes `/actuator/health`.
2. `infra/docker-compose.yml`: 4 Postgres instances (inventory, reservation, payment, notification) on different ports, Redpanda single node (+ console optional), Redis 7, `grafana/otel-lgtm`. Healthchecks on all.
3. Flyway baseline migration per service (empty-ish; create `outbox` and `processed_message` tables in every service that needs them, per `docs/01-architecture.md`).
4. `common` module: the event envelope record (`eventId, type, aggregateId, occurredAt, schemaVersion, traceparent, payload`) and its JSON (de)serialization. Nothing else.
5. Makefile: `up`, `down`, `test`, `build`, `logs`.
6. GitHub Actions: build + `make test` on every push, with Testcontainers working in CI.
7. One Testcontainers smoke test per service proving it connects to its own Postgres.
8. ADR `docs/adr/0001-monorepo-and-versions.md` (Java/Spring versions chosen and why).

**Do not:** write business logic, endpoints beyond health, or Kafka code yet.

**Definition of Done:** `make up` brings everything healthy; `make test` green twice in a row; CI green; `docs/phase-0-notes.md` written (per the Teaching rule).
