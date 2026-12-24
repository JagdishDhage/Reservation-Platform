# 03: The 10 failure modes (this IS the project)

For each: **Naive behavior -> Why it breaks -> Fix -> Proof -> Number to record.**
Each has a flag `demo.naive.<name>=true`, a test, `make demo-<name>`, and a row in `docs/results/results.md`.

| # | Name (flag / make target) | Phase |
|---|---|---|
| 1 | dual-write | 2 |
| 2 | double-submit | 2 |
| 3 | duplicate-delivery | 2 |
| 4 | last-slot-race | 1 |
| 5 | saga-compensation | 3 |
| 6 | cache-stampede | 4 |
| 7 | poison-message | 5 |
| 8 | cascading-failure | 5 |
| 9 | tracing-drill | 6 |
| 10 | load-report | 8 |

---

### 1. Dual write (lost event)
- **Naive:** `reservationRepo.save(r); kafka.send(event);` in one method.
- **Break:** kill the service between the two lines (the demo uses a failpoint). DB has the reservation; no event ever sent. The saga silently stalls.
- **Fix:** outbox table written in the same transaction; poller publishes with `FOR UPDATE SKIP LOCKED`; mark sent after the broker ack.
- **Proof:** test with failpoint after commit and before publish; after restart the event is delivered. Run 1000 reservations with random kills: lost events = 0.
- **Record:** lost events naive vs fixed; publish lag p95.

### 2. Double submit (duplicate request)
- **Naive:** POST creates a new reservation every time.
- **Break:** client retries after a timeout; two reservations and two charges.
- **Fix:** `Idempotency-Key` (Redis `NX` + Postgres unique constraint). Repeat returns the original response; concurrent duplicates wait on `IN_PROGRESS`.
- **Proof:** 50 parallel requests with one key: exactly 1 reservation, 1 payment, 50 identical responses.
- **Record:** duplicates created naive vs fixed.

### 3. Duplicate delivery (at-least-once)
- **Naive:** consumer applies every message it receives.
- **Break:** redeliver the same `PaymentRequested` (kill consumer before offset commit): customer charged twice.
- **Fix:** `processed_message(eventId PK)` inserted in the same transaction as the effect.
- **Proof:** publish the same event 100 times: effect applied once. Also a crash-before-commit test.
- **Record:** double effects naive vs fixed.

### 4. Last-slot race (oversell)
- **Naive:** read `available`, check in Java, write `available - 1`.
- **Break:** slot capacity 1, 500 concurrent requests: several succeed (oversold).
- **Fix:** single conditional UPDATE (rows affected = 1). Also demonstrate a Redis lock variant and show why it is insufficient (lock TTL expires during a paused holder: two winners).
- **Proof:** concurrency test on real Postgres: exactly 1 winner for capacity 1; for capacity N exactly N winners.
- **Record:** oversold count naive vs fixed; p95 latency; throughput.

### 5. Saga compensation (and failed compensation)
- **Naive:** payment fails and the slot stays held forever (leak).
- **Break:** payment service fails 30% of charges; capacity slowly drains to zero with nobody holding anything real.
- **Fix:** `PaymentFailed` triggers `ReleaseSlot`. If release fails: retry with backoff, then `COMPENSATION_FAILED` + DLQ. Hold expiry job as a safety net.
- **Proof:** chaos run with 30% payment failures; invariant `available + active holds = capacity` holds throughout. A forced release failure ends in `COMPENSATION_FAILED`, then replay fixes it.
- **Record:** leaked capacity naive vs fixed.

### 6. Cache stampede
- **Naive:** `GET /slots/{id}` reads Redis; on miss reads DB; sets TTL 30s.
- **Break:** key expires under 1000 concurrent readers: 1000 DB queries at once; latency spike.
- **Fix:** single-flight rebuild lock (or stale-while-revalidate), TTL jitter, negative caching.
- **Proof:** count DB queries during an expiry under load.
- **Record:** DB queries per expiry (naive vs fixed); p99 during expiry.

### 7. Poison message
- **Naive:** consumer throws on a malformed event; it retries forever and blocks the partition.
- **Break:** one bad message at offset N: everything behind it stalls.
- **Fix:** bounded retries with backoff (`.retry` topic), then `.dlq`; consumer continues. A `replay` CLI re-publishes from the DLQ after a fix.
- **Proof:** insert a poison message among 100 good ones: 100 processed, 1 parked in DLQ, then replayed successfully after the fix.
- **Record:** time blocked naive vs fixed; messages parked.

### 8. Cascading failure
- **Naive:** Reservation calls Inventory (availability pre-check) over HTTP with no timeout.
- **Break:** inject 5 s latency in Inventory: Reservation threads pile up, gateway errors spread, the whole system looks down.
- **Fix:** 500 ms timeout, circuit breaker, bulkhead, fallback (accept the request and rely on the authoritative async hold, or return 503 with `Retry-After`).
- **Proof:** latency injection (chaos switch or Toxiproxy): Reservation stays responsive; the breaker opens and recovers.
- **Record:** gateway error rate and p99, naive vs fixed.

### 9. Tracing drill
- **Goal:** one trace id follows HTTP and Kafka hops across all 5 services.
- **Proof:** inject 2 s latency in Payment; from the Grafana dashboard find the slow span in under 60 seconds. Record how long it took you.
- **Record:** screenshot of the trace + the dashboard in `docs/results/`.

### 10. Load report
- **Goal:** the table that goes on the resume.
- k6 scenarios: steady 100 VUs, spike 500 VUs, last-slot race, chaos (30% payment failures, Redis killed).
- **Record:** throughput, p50/p95/p99, error rate, oversold = 0, leaked capacity = 0, duplicates = 0. All in `docs/results/results.md` with the exact machine used.
