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
| 7 | poison-message | time blocked / messages parked | NOT RUN | NOT RUN | |
| 8 | cascading-failure | gateway error rate, p99 | NOT RUN | NOT RUN | |
| 9 | tracing-drill | time to find slow span | NOT RUN | NOT RUN | |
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
