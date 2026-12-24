# Phase 0 notes: skeleton, infrastructure, CI

## What was built

1. A Maven monorepo: `common` plus 5 Spring Boot 4.1 services on Java 25, each exposing `/actuator/health`.
2. `infra/docker-compose.yml`: 4 Postgres 16 (one per service), Redpanda, Redis 7, Grafana LGTM, plus the 5 services, all with healthchecks.
3. Flyway `V1` migrations: `outbox` + `processed_message` in inventory, reservation and payment; only `processed_message` in notification.
4. `common`: the `EventEnvelope` record and `EventEnvelopeCodec` (JSON in and out), with 7 unit tests.
5. One Testcontainers smoke test per service, a Makefile, GitHub Actions CI, and ADR 0001.

```mermaid
flowchart LR
  subgraph services
    GW[gateway :8080]
    INV[inventory :8081]
    RES[reservation :8082]
    PAY[payment :8083]
    NOT[notification :8084]
  end
  GW --> REDIS[(Redis :6379)]
  INV --> PGI[(postgres-inventory :5433<br/>outbox, processed_message)]
  RES --> PGR[(postgres-reservation :5434<br/>outbox, processed_message)]
  PAY --> PGP[(postgres-payment :5435<br/>outbox, processed_message)]
  NOT --> PGN[(postgres-notification :5436<br/>processed_message)]
  RP[(Redpanda :19092<br/>not used until Phase 2)]
  LGTM[(Grafana LGTM :3000<br/>not used until Phase 6)]
```

## Status of the Definition of Done (honest)

| Item | Status |
|---|---|
| All modules compile, jars are packaged | Done, run locally |
| `common` unit tests (7) | Green, run locally |
| Gateway jar boots, `/actuator/health` answers | Checked by hand (Redis correctly showed DOWN because none was running) |
| Testcontainers smoke tests (5) | Green locally (Windows, Docker 29.10.2) and in CI (GitHub Actions run 51640619765) |
| `make up` brings everything healthy | Done 2026-12-25 from PowerShell: 12/12 containers Healthy, all 5 services HTTP 200 `UP` |
| `make test` green twice in a row | Done locally from PowerShell, 2 consecutive runs, 19 tests each, 0 failures (second run 1:07 min) |
| CI green | Done: first push, `make test` step passed |

All Definition of Done items are met.

## Why each non-obvious decision was made

**One Postgres container per service, each with its own user.**
Why: "database per service" is enforced, not just promised. Inventory has no password for the
reservation database, so cross-service SQL is impossible.
If removed (one shared database): services start joining each other's tables, and a schema change
in one service breaks another. You have built a distributed monolith: all the network problems,
none of the independence.

**`outbox` and `processed_message` exist from day one.**
Why: they are the reliability core of the project (Phase 2). Creating them now means every service
starts with the same shape.
`outbox.id` equals the event's `eventId`. So if the publisher sends a row twice, both copies have
the same id and the consumer's `processed_message` primary key drops the second one.
The partial index `WHERE published_at IS NULL` keeps the publisher's "find unsent rows" query fast,
because sent rows (most of them, over time) are not in the index.
Notification has no outbox because it never publishes. An outbox there would be unused.

**`EventEnvelope` keeps `payload` as raw JSON (`JsonNode`).**
Why: the envelope stays generic. Each service maps the payload to its own record, so no service
depends on another service's Java classes.
If removed (a shared class per event type in `common`): every payload change forces a rebuild and
redeploy of every service, and `common` slowly fills with business logic.

**The envelope validates itself in its constructor (eventId, aggregateId, type, schemaVersion).**
Why: an event without an `eventId` cannot be deduplicated, so it must never reach the outbox or
be accepted from Kafka.
If removed: a broken event is accepted silently, and the idempotency guarantee quietly disappears
for that message.

**The codec ignores unknown JSON fields.**
Why: a producer can add a field without breaking consumers that have not been redeployed yet.
If removed: adding one optional field breaks every consumer until all of them are redeployed.

**Plain JDBC (`JdbcClient`) instead of JPA.** See ADR 0001: the important SQL in this project
(conditional UPDATE, `SKIP LOCKED`) is hand-written anyway, and plain JDBC makes "what SQL ran,
and when?" easy to answer.

**Testcontainers with real Postgres, not H2.**
Why: H2 is a different database. It does not behave like Postgres for `SKIP LOCKED`, `JSONB`,
partial indexes or concurrent updates. A test that passes on H2 proves nothing about production.

**`make up` uses `docker compose up --wait`.**
Why: "started" is not "ready". `--wait` returns only when every healthcheck passes, so a green
`make up` means the stack really works.

**Jars are built on the host, and the Dockerfile only copies them.**
Why: the image build takes seconds, and there is no second Maven cache inside Docker. The
Dockerfile is one file for all 5 services, with a `MODULE` build argument choosing the jar.

**The gateway's smoke test checks Redis, not Postgres.** The gateway owns no database by design,
so its equivalent proof is "boots and reaches its Redis".

## Commands

```bash
# Works in PowerShell, cmd, Git Bash, Linux and macOS (needs Docker running and GNU make).
make build        # compile and package
make test         # all tests; Testcontainers starts real Postgres/Redis containers
make up           # start the whole stack and wait until healthy, then print health
make health       # print every service's /actuator/health again
make logs         # follow logs
make down         # stop and delete all data
```

How to read `make health` output (service name, then its health JSON and HTTP code):

```
gateway :8080
{"components":{...,"redis":{"status":"UP"},...},"status":"UP"} [HTTP 200]
inventory-service :8081
{"components":{"db":{"status":"UP"},...},"status":"UP"} [HTTP 200]
```

- The last `"status"` is the overall result. It is `UP` only if every component is `UP`.
- `db` is the service's own Postgres. `redis` is the gateway's Redis.
- `[HTTP 000]` means nothing is listening on that port (service not running).
- If a component says `DOWN`, the HTTP status is 503: that is how Docker and Kubernetes
  healthchecks notice it.

## Interview questions

1. **Why one database per service? What do you lose?**
   Each service owns and changes its schema independently, and no hidden coupling grows through
   shared tables. You lose joins and cross-service transactions. That loss is exactly why the
   project needs a saga and an outbox later.

2. **What lives in `common`, and why is it so small?**
   Only the event envelope and its JSON codec (later, also idempotency and outbox helpers). No
   business logic and no event classes, because shared domain code couples services: changing it
   forces every service to redeploy together.

3. **Why does every service have `processed_message` from the start?**
   Kafka delivers at least once, so a consumer will sometimes see the same event twice. Inserting
   the `eventId` into `processed_message` in the same transaction as the effect turns "delivered
   twice" into "applied once".

4. **Why Testcontainers instead of H2 or mocks?**
   Concurrency and locking bugs only show up on the real database engine. H2 behaves differently
   from Postgres, so a green H2 test can hide an oversell bug that happens in production.

5. **Your `make up` finished. How do you know the system is actually healthy, not just started?**
   `docker compose up --wait` blocks until every container's healthcheck passes: `pg_isready` for
   Postgres, `rpk cluster health` for Redpanda, `redis-cli ping` for Redis, and
   `/actuator/health` for the services (the full endpoint, which includes the `db` or `redis` component; the narrower `readiness` group does not check the database by default). Then `make health` prints every component's
   status.
