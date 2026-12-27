# Results

Rule: every number here comes from a real run (CLAUDE.md hard rule 8). A row with no run says `NOT RUN`.

Machine for all runs so far: Intel Core i5-13450HX (10 cores / 16 threads), 15.7 GB RAM,
Windows 11 Home, Docker Desktop 29.10.2 (16 CPUs, 7.6 GB for Docker), Java 25, Postgres 16.
Service containers are limited to 512 MB each, Hikari pool = 10 connections (default).

## Summary

| # | Failure mode | Metric | Naive | Fixed | Run date / command |
|---|---|---|---|---|---|
| 1 | dual-write | lost events, 100 reservations with simulated crashes (demo) | 22 | 0 | 2026-12-26, `make demo-dual-write` |
| 2 | double-submit | reservations from 50 parallel POSTs, one Idempotency-Key (demo) | 50 | 1 | 2026-12-26, `make demo-double-submit` |
| 2 | double-submit | same, with Redis unreachable (Postgres UNIQUE only) | n/a | 1 | 2026-12-26, `make demo-double-submit` |
| 3 | duplicate-delivery | SlotHeld answers from one event handled 100 times (demo) | 100 | 1 | 2026-12-26, `make demo-duplicate-delivery` |
| 4 | last-slot-race | oversold seats, capacity 1, 200 concurrent (k6 over HTTP) | 2 | 0 | 2026-12-26, `make load-last-slot-race` |
| 4 | last-slot-race | extra seats sold, 100 VUs x 20 s on one slot (k6) | 6,317 | 0 | 2026-12-26, `make load-last-slot-race` |
| 4 | last-slot-race | oversold seats, 12 rounds x 200 threads, real Postgres (demo) | 481 | 0 | 2026-12-26, `make demo-last-slot-race` |
| 4 | last-slot-race | Redis lock, holder paused 3x TTL: holds on capacity 1 | 2 | n/a (fix uses no lock) | 2026-12-26, `make demo-last-slot-race` |
| 5 | saga-compensation | leaked seats, 1000 reservations, 30% payment failures (real stack) | 294 | 0 | 2026-12-26, `make demo-saga-compensation` |
| 5 | saga-compensation | capacity invariant violations during that run | 0 (274 samples) | 0 (312 samples) | 2026-12-26, `make demo-saga-compensation` |
| 6 | cache-stampede | Postgres queries per expiry, 1000 readers, Postgres slow (300 ms), mean of 3 | 1000 | 1 | 2026-12-27, `make demo-cache-stampede` |
| 6 | cache-stampede | same, Postgres fast (~1 ms), mean of 3 (rounds: 24, 1000, 106 vs 1, 1, 1) | 376.7 | 1 | 2026-12-27, `make demo-cache-stampede` |
| 6 | cache-stampede | read p99 during the expiry, Postgres slow, range over 3 rounds | 249-274 ms | 203-224 ms | 2026-12-27, `make demo-cache-stampede` |
| - | redis-down | 5xx / failed requests while Redis stopped 15 s under traffic (gateway) | n/a | 0 of 1370 | 2026-12-27, `make demo-redis-down` |
| - | redis-down | duplicate reservations per key / leaked seats after the run | n/a | 0 / 0 | 2026-12-27, `make demo-redis-down` |
| 7 | poison-message | good events behind one poison handled within 20 s (50 behind it, one partition) | 0 of 50 | 50 of 50 | 2026-12-27, `make demo-poison-message` |
| 7 | poison-message | time blocked / messages parked | until the fix (20 s watched) / 0 | 0 s (poison moved to .retry) / 1 after 4 tries | 2026-12-27, `make demo-poison-message` |
| 8 | cascading-failure | POST /reservations through the gateway, inventory +5 s: failed / slower than 2 s / p99 | 0% / 94.3% / 7484 ms | 0% / 0% / 511 ms | 2026-12-27, `make demo-cascading-failure` |
| 8 | cascading-failure | GET /slots/{id} (never calls reservation) during that time: slower than 2 s / p99 | 12.9% / 2609 ms | 0% / 17 ms | 2026-12-27, `make demo-cascading-failure` |
| 9 | tracing-drill | services / spans in one reservation's trace (5 traces) | n/a | 5 / 42 | 2026-12-27, `make demo-tracing-drill` |
| 9 | tracing-drill | slow span found automatically (payment +2 s): payment.provider.charge, self time | n/a | 5 of 5 traces, 2001 ms | 2026-12-27, `make demo-tracing-drill` |
| 9 | tracing-drill | time for a person to find the slow span using only Grafana | n/a | NOT RUN | owner, see `docs/results/tracing-drill.md` |
| - | rolling-update (Phase 7, k3d) | failed requests while gateway, inventory and reservation are rolled at once, 20 POST/s + 10 GET/s through the gateway | 300 of 4,501 (6.7%) | 1 of 18,007 over 4 runs (0, 0, 0 in runs 2-4) | 2026-12-27, `make demo-rolling-update` |
| - | rolling-update (Phase 7, k3d) | accepted reservations not CONFIRMED after the run | 0 of 2,798 | 0 in every run | 2026-12-27, `make demo-rolling-update` |
| - | pod-kill (Phase 7, k3d) | SIGKILL to a reservation JVM and the payment JVM under load, 2 runs: failed requests / reservations not CONFIRMED | n/a | run 1: 0 of 2,701 / 0 of 1,801; run 2: 13 of 2,702 (all before the first kill, see detail) / 0 of 1,802 | 2026-12-27, `make demo-pod-kill` |
| - | aws-subset (Phase 7) | gateway + reservation on k3s on one EC2 instance | n/a | NOT RUN (manifests tested on k3d, see `docs/deployment.md`) | |
| 10 | load-report | throughput, p50/p95/p99 | NOT RUN | NOT RUN | |

## 1. Dual write: detail (`make demo-dual-write`, 2026-12-26)

100 reservations against real Postgres and Redpanda (Testcontainers). Crashes are simulated by
throwing an exception at the dangerous line. The random generator has a fixed seed (42), so
the same requests "crash" on every run.

| Strategy | Reservations | Crashes | Events on the topic (distinct) | Lost |
|---|---|---|---|---|
| naive `save()` then `kafka.send()`, 30% crash chance between them | 100 | 22 | 78 | 22 |
| outbox + publisher (batch 10), 3% crash chance after each broker ack | 100 | 2 | 100 | 0 |

How to read it:
- Naive: each crash happened after the DB commit and before the send. The reservation exists,
  the event does not, and nothing will ever retry it: 22 reservations stay `PENDING` forever.
- Outbox: the event row commits with the reservation, so a crash cannot separate them. The
  publisher crashed twice; each time the batch's "mark published" transaction rolled back, and
  the next run sent those rows again. That produced 20 duplicate copies on the topic (2 crashes
  x batch of 10), all with their original `eventId`. Duplicates are the price of
  at-least-once delivery; failure mode 3 shows the consumer absorbing them.

## 2. Double submit: detail (`make demo-double-submit`, 2026-12-26)

50 HTTP requests fired in parallel at the real reservation-service (Testcontainers Postgres,
Redis), all with the same `Idempotency-Key`.

| Strategy | Reservations created | Responses with the same reservation id |
|---|---|---|
| naive: key ignored | 50 | - |
| Redis `SET NX` + Postgres UNIQUE | 1 | 50/50 |
| Redis unreachable, Postgres UNIQUE only | 1 | 50/50 |

The third row is the important one: Redis is a speed-up, not the guarantee (CLAUDE.md rule 1).

## 3. Duplicate delivery: detail (`make demo-duplicate-delivery`, 2026-12-26)

The same `ReservationRequested` event (one `eventId`) handled 100 times by inventory-service on
real Postgres.

| Consumer | Seats held | SlotHeld events emitted |
|---|---|---|
| naive: apply every delivery | 1 | 100 |
| inbox: `processed_message` in the same transaction | 1 | 1 |
| inbox, first attempt crashes before commit, then redelivered | 1 | 1 |

Why the naive seat count is still 1: the Phase 1 `slot_hold` primary key already blocks a second
hold for the same reservation. The damage is in the 100 answers: from Phase 3 on, each
`SlotHeld` makes reservation-service request a payment.

## 4. Last-slot race: detail

### k6 over HTTP (`make load-last-slot-race`, 2026-12-26, one run per mode)

Raw output: `loadtest/results/last-slot-race-naive.md`, `loadtest/results/last-slot-race-fixed.md`.

| Scenario | Metric | Naive | Fixed |
|---|---|---|---|
| last_seat: capacity 1, 200 VUs x 1 request | winners (got a seat) | 3 | 1 |
| | extra seats | 2 | 0 |
| | p95 latency | 1074.2 ms | 205.6 ms |
| sustained: 100 VUs x 20 s, capacity 100,000 | holds granted | 7,052 | 7,567 |
| | `available` decreased by | 735 | 7,567 |
| | extra seats (lost decrements) | 6,317 | 0 |
| | throughput | 352.6 req/s | 378.4 req/s |
| | p50 / p95 / p99 | 280.3 / 347.1 / 394.5 ms | 257.4 / 336.0 / 393.9 ms |
| both | non-200/409 responses | 0 | 0 |

How to read it:
- "Extra seats" = `available + activeHolds - capacity`: seats handed out that do not exist.
- Naive under sustained load: 7,052 people got a seat, but `available` dropped only 735. Every
  racer wrote the same stale value, so 6,317 decrements were lost.
- The last_seat p95 is dominated by the cold start: the make target restarts inventory just
  before each run, so those 200 requests hit a cold JVM. Compare naive and fixed latency on the
  sustained rows, not on last_seat.
- The fix is not slower here: sustained throughput was 378.4 req/s fixed vs 352.6 naive. This is
  one run per mode on a laptop, so treat the difference as noise, not a speedup.

### Demo on real Postgres (`make demo-last-slot-race`, 2026-12-26)

200 threads per round, calling the hold strategies directly (no HTTP). Two runs, same day:

| Strategy | Capacity | Oversold per round (run 1) | Oversold per round (run 2) |
|---|---|---|---|
| naive read-then-write | 1 | 0, 4, 6 | 0, 3, 5 |
| conditional UPDATE | 1 | 0, 0, 0 | 0, 0, 0 |
| naive read-then-write | 10 | 135, 127, 165 | 160, 150, 163 |
| conditional UPDATE | 10 | 0, 0, 0 | 0, 0, 0 |
| Redis lock, no pause | 1 | 0 | 0 |
| Redis lock, holder paused 600 ms (TTL 200 ms) | 1 | 1 | 1 |

Totals: naive 437 (run 1) and 481 (run 2) oversold seats; fixed 0 and 0.

Observation: in both runs the FIRST naive round (capacity 1) did not oversell. A race is
probabilistic; the first round runs on a cold JVM and connection pool. This is why the naive
unit test retries up to 10 fresh slots before declaring "no bug".

## 5. Saga compensation: detail (`make demo-saga-compensation`, 2026-12-26, one run per mode)

Real stack (`docker compose`): inventory, reservation and payment over Redpanda, with the fake
provider declining 30% of charges (`FAIL_RATE=0.3`). One slot with 1000 seats, 1000 reservations
sent by 32 client threads. A sampler read `GET /slots/{id}` every 20 ms during the run.

| | Naive (no compensation) | Fixed |
|---|---|---|
| CONFIRMED | 706 | 717 |
| PAYMENT_FAILED (stuck, not terminal) | 294 | 0 |
| CANCELLED | 0 | 283 |
| REJECTED_NO_SLOT, COMPENSATION_FAILED, EXPIRED | 0 | 0 |
| slot at the end: available / activeHolds | 0 / 1000 | 283 / 717 |
| **leaked seats** (activeHolds - confirmed) | **294** | **0** |
| invariant samples / violations | 274 / 0 | 312 / 0 |
| time until every reservation settled | 8.6 s | 9.5 s |

How to read it:
- The capacity invariant (`available + activeHolds == capacity`) held in BOTH modes. It proves no
  seat was created or lost, not that every held seat has an owner. That is why the leak needs
  its own number.
- Naive: the slot shows "sold out" (available 0) while 294 of its seats belong to nobody. Only
  the hold-expiry job would free them, 10 minutes later (the hold TTL).
- The confirmed counts differ (706 vs 717) because each charge is randomly declined; they are
  two separate runs.

Forced compensation failure on the same stack (2026-12-26, run by hand, commands in
`docs/phase-3-notes.md`): with `INVENTORY_CHAOS_RELEASEFAILRATE=1` and `FAIL_RATE=1`, one
reservation reached `COMPENSATION_FAILED` 32 s after it was created, after 5 `ReleaseSlot`
attempts, and the command was parked on `reservation.events.dlq` (`attempts: 5`). After inventory
was restarted with the rate at 0, `POST /reservations/{id}/compensation/replay` moved it to
`CANCELLED` and the seat came back (available 1, activeHolds 0). A second replay answered 409.

Invariant tests in `make test` (both runs of the Phase 3 DoD, 2026-12-26):

| Test | What it randomises | Result |
|---|---|---|
| `CapacityInvariantTest` (inventory) | 150 reservations on 3 slots of 40 seats; 60% confirmed, 25% released (some duplicated, some retried), 15% abandoned to expiry; 30% of releases fail inside inventory | 0 violations, taken seats == confirmed, both runs |
| `SagaInvariantTest` (reservation) | 150 reservations, 120 seats; 30% payments fail; 50% of ReleaseSlot dropped; 20% duplicate answers | run 1: 82 confirmed, 38 cancelled, 30 rejected, 1 replay, 59 dropped releases. Run 2: same counts, 2 replays, 55 dropped. One final event per reservation, no leak, both runs |

## 6. Cache stampede: detail (`make demo-cache-stampede`, 2026-12-27, one run)

Testcontainers: real Redis 7 and Postgres 16, Hikari pool of 10. Each round caches one slot,
makes its entry expire (`PEXPIRE 1 ms`, then waits until it is gone), and releases 1000 reader
threads at once. "pg loads" is the `slot.view.db.loads` counter: Postgres reads made to answer
`GET /slots/{id}`. One warm-up round per cache is not printed.

Slow Postgres: a table lock blocks every SELECT on `slot` for 300 ms while the readers arrive,
standing in for a slow query or a loaded database.

| Scenario | Cache | Round 1 | Round 2 | Round 3 | p99 ms (rounds) |
|---|---|---|---|---|---|
| Postgres slow (300 ms) | naive cache-aside | 1000 | 1000 | 1000 | 249, 269, 274 |
| Postgres slow (300 ms) | single-flight + jitter | 1 | 1 | 1 | 224, 209, 203 |
| Postgres fast (~1 ms) | naive cache-aside | 24 | 1000 | 106 | 54, 408, 88 |
| Postgres fast (~1 ms) | single-flight + jitter | 1 | 1 | 1 | 115, 149, 96 |

How to read it:
- The fixed cache made exactly one Postgres query per expiry in all 6 rounds, however slow
  Postgres was.
- How many naive readers stampede depends on how long one rebuild takes. With a fast database,
  the first rebuild sometimes lands before most readers ask (24). Sometimes it does not (1000).
  With a slow database, every reader misses, every round. That is when a stampede hurts most,
  because the database is already struggling.
- Latency: with fast Postgres, the fixed cache's reads are slower than a lucky naive round. Its
  waiters poll Redis every 10 ms, and 1000 threads polling one Redis connection adds up. The
  point of the fix is Postgres load (1 query instead of up to 1000), not the latency of a single
  read. Earlier same-day runs during development gave naive counts of 1000, 1000, 194 and 10,
  17, 66 with fast Postgres: the same spread.

## Redis down: detail (`make demo-redis-down`, 2026-12-27, one run)

Real stack (docker compose), all traffic through the gateway with JWTs: 3 demo users x 2 client
threads. Each loop creates a reservation, sends the same request again with the same
Idempotency-Key, and reads the slot. Per-user limit 100 per 10 s (the demo sends faster on
purpose), IP limit out of the way, payments never fail. Slot capacity 10,000. The demo runs
`docker compose stop redis` after 15 s and `docker compose start redis` 15 s later.

| Phase (15 s each) | Requests | 2xx | 429 | 4xx | 5xx | Failed connections | p50 ms | p99 ms | Token refresh |
|---|---|---|---|---|---|---|---|---|---|
| BEFORE (Redis up) | 1534 | 777 | 757 | 0 | 0 | 0 | 14 | 71 | 200 |
| DURING (Redis stopped) | 1370 | 1370 | 0 | 0 | 0 | 0 | 47 | 61 | 503 |
| AFTER (Redis started) | 1446 | 924 | 522 | 0 | 0 | 0 | 21 | 59 | 200 |

After the run, read from inventory and reservation directly:

| Check | Result |
|---|---|
| idempotency keys answered 202 / reservations / keys with more than one reservation | 1201 / 1201 / 0 |
| sagas not finished after 2 min / CONFIRMED | 0 / 1201 |
| slot: available + activeHolds == capacity | 8799 + 1201 == 10000, true |
| leaked seats (activeHolds - confirmed) | 0 |
| first 429 after `docker compose start redis` returned | 8.6 s |

How to read it:
- DURING: zero 429s means rate limiting failed open. Every other request still answered 2xx,
  with the cache, the guard and idempotency served by Postgres. The p50 is higher because every
  request now does real work; BEFORE, half were cheap 429 answers.
- Refresh answered 503 only while Redis was down (the denylist fails closed, ADR 0007).
- The 8.6 s until rate limiting worked again is the Lettuce client's reconnect backoff.
- Redis restarted empty (no persistence in compose), so the rate-limit buckets, cache entries,
  idempotency markers and guard counters were all gone. Correctness did not change.

## 7. Poison message: detail (`make demo-poison-message`, 2026-12-27, one run per mode)

Testcontainers (real Redpanda and Postgres), the real inventory consumer. 101 ReservationRequested
events on ONE partition, the poison at position 51. The poison is a chosen event id that makes
the handler throw (chaos switch `PoisonPill`, standing in for a consumer bug) until it is
"cured" (the fix is deployed). Production retry settings: 4 tries, 1 s / 2 s / 4 s apart.
Times are from the first send, so they include the consumer joining its group (about 3.5 s).

| | Naive: retry in place forever | Fixed: `.retry` topic, then `.dlq` |
|---|---|---|
| events before the poison handled | 50 at 3.7 s | (all 100 good at 3.9 s) |
| events behind the poison handled | 0 of 50 after 20 more seconds | 50 of 50, at 3.9 s with the rest |
| poison | retried every second, blocking the partition | parked on `reservation.events.dlq` at 11.1 s, attempts 4 |
| after the fix | all 101 handled 0.6 s after the cure | replay tool republished 1 record: 101 handled 0.5 s later |

How to read it:
- Naive: the partition's position stays on the bad record. Kafka delivers a partition in order,
  so the 50 events behind it waited the whole time. In the system that means 50 reservations
  stuck `PENDING` until someone ships a fix.
- Fixed: the poison left the partition at once. The time between 3.9 s and 11.1 s is its three
  retries (1 + 2 + 4 s of backoff). Nothing else waited for it.
- Also checked by hand on the stack: one malformed record sent to `reservation.events` was parked
  twice, once by inventory and once by payment, each with attempts 1 and
  `EventSerializationException`, and `make replay-dlq ARGS="--group inventory-service --dry-run"`
  selected only inventory's copy.

## 8. Cascading failure: detail (`make demo-cascading-failure`, 2026-12-27, one run per mode)

k6 on the host, through the gateway with JWTs (3 demo users, rate limits lifted). 50
`POST /reservations` per second and 20 `GET /slots/{id}` per second for 75 s. Inventory's
`GET /slots/{id}/availability` (the pre-check reservation makes) gets 5000 ms slower from 15 s to
45 s. A request counts in the phase in which it started. "Failed" = not 202/200 within 10 s.
"Slow" = answered, but after more than 2 s. Full tables: `loadtest/results/cascading-failure-*.md`.

| Request | Phase | Naive: requests / failed / slow / p50 / p99 ms | Fixed: requests / failed / slow / p50 / p99 ms |
|---|---|---|---|
| POST /reservations | before (0-15 s) | 750 / 0% / 0% / 14 / 591 | 750 / 0% / 0% / 12 / 460 |
| POST /reservations | during (15-45 s) | 1286 / 0% / 94.3% / 5526 / 7484 | 1500 / 0% / 0% / 8 / 511 |
| POST /reservations | after (45-75 s) | 1500 / 0% / 0% / 12 / 72 | 1501 / 0% / 0% / 9 / 34 |
| GET /slots/{id} | before | 300 / 0% / 0% / 4 / 17 | 300 / 0% / 0% / 4 / 14 |
| GET /slots/{id} | during | 597 / 0% / 12.9% / 776 / 2609 | 600 / 0% / 0% / 4 / 17 |
| GET /slots/{id} | after | 601 / 0% / 0% / 4 / 35 | 601 / 0% / 0% / 4 / 16 |

Circuit breaker (fixed run), sampled once a second from reservation's metrics:
CLOSED, then OPEN at 16 s (1 s after the slowdown began), HALF_OPEN at 21 s, OPEN at 22 s,
HALF_OPEN at 32 s, OPEN at 33 s, HALF_OPEN at 43 s, OPEN at 44 s, and CLOSED at 49 s (4 s after
the fix). Sampling once a second misses some short HALF_OPEN periods (one lasts only as long as
its 3 trial calls). After the run, reservation's fallback counter read 1625 `breaker_open`,
44 `call_failed` (timeouts) and 17 `bulkhead_full`.

How to read it:
- Naive: no request failed within 10 s, but 94% of reservations took over 2 s (median 5.5 s).
  Reservation's 200 request threads were all waiting on inventory, so new requests queued.
- The failure spread to a path that never touches reservation. `GET /slots/{id}` goes gateway
  to inventory, and inventory's own threads were stuck in the slow availability calls: p99 rose
  from 17 ms to 2.6 s.
- Naive started only 1286 reservations during the slowdown, not 1500. k6 dropped the rest,
  most likely because it could not start new VUs fast enough while requests piled up. They are
  not counted as failures.
- Fixed: the breaker opened after the first timeouts. From then on, reservations were accepted
  without asking inventory (fallback = accept, ADR 0008), in milliseconds. The p99 of 511 ms is
  the 500 ms timeout, paid only by the few calls made while the breaker was closed or half-open.
  Inventory received about 60 slow calls instead of about 1500, so slot reads were unaffected.
- The breaker closed again 4 s after inventory healed, without anyone touching it.

## 9. Tracing drill: detail (`make demo-tracing-drill`, 2026-12-27, one run each)

Full write-up, steps for the human drill and its result table: `docs/results/tracing-drill.md`.
5 reservations through the gateway, one per second; each trace read back from Tempo.

| | Baseline (LATENCY_MS=0) | Payment LATENCY_MS=2000 |
|---|---|---|
| Spans / services per trace | 42 / 5 | 42 / 5 |
| Saga decided after (gateway start to final status) | 292-440 ms | 2376-6279 ms |
| Slowest span by self time | at most 37 ms, varies | `payment.provider.charge`, 2001 ms, 5 of 5 |

How to read it:
- One trace id covers all 5 services and all 5 outbox hops. There is no naive variant to
  compare: without ADR 0009 the trace would simply stop at the first outbox.
- With 2 s injected, the decision time grows by about 1 s per reservation: one arrives every
  second, payment takes 2 s each and handles them one at a time, so a queue builds.
- The human drill time is NOT RUN until the owner does it (CLAUDE.md rule 8).

## Phase 7: Kubernetes demos, detail (k3d, 2026-12-27)

Setup: one-node k3d cluster on the machine above; the 5 services as Deployments (gateway,
inventory and reservation with 2 pods each, 512 Mi each); datastores in docker-compose
(ADR 0010). Traffic: k6 through the gateway at localhost:8080, 20 POST /reservations/s + 10
GET /slots/{id}/s, as alice, bob and carol. Failed = not 202/200 within 10 s, first attempt.
After each run every accepted reservation is followed to its final status through the gateway.

### Rolling update (`make demo-rolling-update`)

At 15 s, `kubectl rollout restart` for gateway, inventory-service and reservation-service at once.
Traffic runs for 150 s.

| Run | Manifests | Rollouts reported done at | POST failed | GET failed | POST p99 / max ms | Reservations CONFIRMED |
|---|---|---|---|---|---|---|
| naive | no probes, no preStop | 17 s, 18 s, 19 s | 202 of 3,000 | 98 of 1,501 | 1765 / 3309 | 2,798 of 2,798 |
| fixed 1 | probes, maxUnavailable 0, preStop 10 s, graceful shutdown | 37 s, 44 s, 45 s | 1 of 3,001 (HTTP 500) | 0 of 1,501 | 94 / 2497 | 3,000 of 3,000 |
| fixed 2 | same | 35 s, 38 s, 38 s | 0 of 3,001 | 0 of 1,501 | 69 / 2381 | 3,002 of 3,002 |
| fixed 3 | same | 32 s, 41 s, 42 s | 0 of 3,001 | 0 of 1,501 | 74 / 1851 | 3,002 of 3,002 |
| fixed 4 | same | 32 s, 39 s, 40 s | 0 of 3,000 | 0 of 1,501 | 73 / 1897 | 3,001 of 3,001 |

How to read it:
- Naive: Kubernetes reported all three rollouts finished within 4 s: with no readiness probe a pod
  counts as ready when its process starts. All 300 failures fell between 15 and 30 s, the time the
  new JVMs took to start listening. 293 got no answer (connection refused), 7 got HTTP 500.
- Fixed: rollouts take 20 to 30 s because each new pod must pass its readiness probe before an
  old one is removed. Run 1 had one HTTP 500 on a POST, in the 35-40 s window, when the gateway's
  last old pod was stopping. The cause was not captured: the pod that answered was already gone,
  and Tempo had no error span for it. Since then k6 logs each failure's body and traceparent. My
  untested suspicion is the keep-alive race: the gateway reuses an idle connection that a stopping
  backend has just closed; Java's HTTP client retries GETs on a fresh connection by itself but
  not POSTs. Not fixed, because the cause is not proven.
- The p99 stays under 100 ms in the fixed runs; the max (about 2 s) is a request that waited for a
  freshly started JVM.

### Pod crash (`make demo-pod-kill`)

At 20 s the JVM of one reservation-service pod is killed with SIGKILL (from the k3d node), at 40 s
the JVM of the only payment-service pod. Traffic runs for 90 s; failed POSTs would be retried once
with the same Idempotency-Key.

| | Run 1 | Run 2 (right after `k3d cluster start`) |
|---|---|---|
| Containers | both exited with code 137 (SIGKILL), restarted by the kubelet; JVMs back in 5.6 s (reservation) and 4.5 s (payment) | same; reservation ready again 20 s after its kill, payment 9 s |
| Requests | 1,800 POST + 901 GET, 0 failed | 1,801 POST + 901 GET, 13 failed (9 POST, 4 GET), all timed out (10 s) and all started between 10 and 15 s, before the first kill at 20 s; the 9 POSTs succeeded when retried with the same key |
| Reservations | 1,801 accepted, 1,801 CONFIRMED | 1,802 accepted, 1,802 CONFIRMED |
| Seats | 98,199 + 1,801 = 100,000; holds = accepted | 98,198 + 1,802 = 100,000; holds = accepted |

The 13 timeouts in run 2 are not from the kills (they came 5 to 10 s earlier). The cluster had
been restarted minutes before (`k3d cluster start` after `make test`). Tempo has no slow trace for
that window, so those requests never reached a gateway JVM: they stalled in front of it (the k3d
load balancer or the node's routing). The exact cause was not found.

How to read it: no request failed at the moment of a kill, in either run. When a container dies,
the kubelet marks the pod not ready at once, and the Service stops routing to it; a request fails
only if it was inside the JVM at that instant (each takes about 15 ms). All sagas finished, including any whose step
the killed JVMs were handling at that moment (the demo does not count how many there were): work
committed to the outbox was published by the other reservation pod or after the restart, and
Kafka redelivered what the payment JVM had not committed. An earlier
version used `kubectl delete pod --force`, which is a polite exit rather than a crash, so it was
replaced.

