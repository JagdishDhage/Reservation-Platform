# 02: Why (the interview material)

Format: **Decision -> Why -> Alternative rejected -> What breaks without it.**
Learn these. Most interview questions are one of these in disguise.

---

## 0. "Why microservices at all?" (say this FIRST, it signals seniority)

Honest answer: **for this domain a well-built monolith is the better engineering choice.** I run my production platform (BotLeague) as a modular monolith for exactly that reason. I built this project to learn and measure what changes when the boundary becomes a network: partial failure, duplicate delivery, no shared transaction, and ordering. Each of those is a real failure mode I reproduced and fixed.

## 1. Database per service
- **Why:** each service can change its schema and scale on its own; no hidden coupling through shared tables.
- **Rejected:** shared database (it is a distributed monolith with extra network hops).
- **Cost:** no joins and no cross-service transaction. That cost is what forces the saga. Say this out loud.

## 2. Events over Kafka-compatible Redpanda
- **Why:** async decoupling; a slow or dead Payment service does not stop Reservation from accepting requests; events are replayable.
- **Why Redpanda:** speaks the Kafka API, one binary, no ZooKeeper, fits in about 1 GB RAM. Code is plain Spring Kafka, so it transfers to Kafka. I say "Kafka-compatible", never "I ran Kafka in production".
- **Rejected:** synchronous REST chains (one slow service stalls the whole chain; failure cascades).

## 3. Transactional outbox
- **Problem:** `save(); kafka.send();` has two systems and no shared transaction. Crash between them and the DB says "reserved" but nobody was told (or the reverse).
- **Fix:** write the event into an `outbox` table in the SAME DB transaction as the business change. A poller publishes it. Atomic by construction.
- **Rejected:** 2PC/XA (slow, brittle, not supported by Kafka); "send first then save" (event for a rolled-back change).
- **Trade-off:** delivery is at-least-once, so duplicates are possible, which leads to #4.

## 4. Inbox / `processed_message` (idempotent consumer)
- **Problem:** the broker redelivers (consumer crash before offset commit, rebalance). Charging twice is unacceptable.
- **Fix:** insert `eventId` into `processed_message` in the same transaction as the effect. Primary-key violation means already done, so skip.
- **Why "exactly-once effect" not "exactly-once delivery":** delivery cannot be exactly-once over a network; the EFFECT can be.

## 5. Idempotency keys on the API
- **Problem:** client times out and retries POST; user is double-charged or double-booked.
- **Fix:** client sends `Idempotency-Key`. First request does the work and stores the result; repeats return the stored result.
- **Why Redis AND Postgres:** Redis makes the check fast and handles concurrent in-flight duplicates (`NX` + `IN_PROGRESS`); the unique constraint in Postgres is the durable guarantee if Redis forgets.

## 6. Conditional UPDATE for the last slot (not a lock)
- **Problem:** two requests both read `available = 1`, both decrement, you oversell.
- **Fix:** `UPDATE ... SET available = available - 1 WHERE id = ? AND available > 0`; success means rows affected = 1. The database serializes it atomically.
- **Why not a Redis distributed lock:** locks can expire while the holder is paused (GC, network), so two holders believe they own it. Fixing that needs fencing tokens, and at that point the database is already doing the job. A lock may reduce contention; it can never be the source of truth.
- **Why not `SELECT ... FOR UPDATE`:** works, but holds a connection and a row lock across a round-trip. The single statement is shorter and has no lock held in app code. (I already saw connection-hold problems in my own load tests.)

## 7. Orchestrated saga (not choreography)
- **Problem:** no cross-service transaction, so "reserve slot + charge card + confirm" cannot be atomic.
- **Fix:** a sequence of local transactions; each has a compensating action (release the slot).
- **Why orchestrated by Reservation:** one place owns the state machine, so it is easy to reason about, test and debug. Choreography (everyone reacts to everyone) is looser but the flow becomes invisible.
- **Honest trade-off:** Reservation becomes a coordinator with more knowledge; acceptable at 5 services.

## 8. Compensation can fail too
- **Why it matters:** "release slot" is just another network call. If it fails forever, you leak capacity.
- **Fix:** bounded retries with backoff, then `COMPENSATION_FAILED`, DLQ, alert, manual replay. Plus an invariant test: `available + active holds = capacity`, always.

## 9. Redis as helper, never truth
- **Why:** Redis can lose data (restart, eviction, failover). If correctness depends on it, an outage becomes data corruption.
- **Test:** kill Redis during load. Expect slower, not wrong.

## 10. Cache stampede protection
- **Problem:** a hot key expires and 1000 requests all hit the DB at once.
- **Fix:** single-flight (one request rebuilds, others wait or serve stale), TTL jitter so keys do not expire together, short negative-cache for missing keys.

## 11. Retry topic + DLQ + replay
- **Problem:** a poison message (bad payload, bug) throws forever and blocks that partition.
- **Fix:** a few retries with backoff via a retry topic, then park in `<topic>.dlq`. A replay CLI re-publishes after a fix. Never silently drop; never block forever.

## 12. Timeouts, circuit breaker, bulkhead (Resilience4j)
- **Problem:** a slow dependency ties up all your threads; the failure spreads upstream.
- **Fix:** hard timeout (fail fast), circuit breaker (stop calling a sick service, let it recover), bulkhead (limit concurrent calls so one dependency cannot eat the whole pool), fallback (degrade gracefully).

## 13. Observability (trace + metrics)
- **Why:** in a distributed system "it's slow" is unanswerable without a trace. Propagate `traceparent` in HTTP headers AND Kafka headers so one trace spans the whole saga.
- **Drill:** inject 2 s latency in Payment and find it from the dashboard in under 60 seconds.

## 14. Testcontainers with real infra
- **Why:** concurrency bugs only show up on a real database; H2 or mocks would pass while production breaks. This is the same principle as my existing concurrency tests on real PostgreSQL.

## 15. Why numbers (k6 before/after)
- Claims without measurements are opinions. Every fix has a before/after number in `docs/results/results.md`.
