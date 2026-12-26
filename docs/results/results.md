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
| 5 | saga-compensation | leaked capacity | NOT RUN | NOT RUN | |
| 6 | cache-stampede | DB queries per expiry | NOT RUN | NOT RUN | |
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
