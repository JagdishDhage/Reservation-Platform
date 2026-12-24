# Phase 1: Inventory + the last-slot race (failure mode 4)

---

Read `CLAUDE.md`, `docs/01-architecture.md`, and failure mode 4 in `docs/03-failure-modes.md`. Do ONLY Phase 1.

**Goal:** a working inventory-service with slots, and a proven, measured fix for overselling. Synchronous HTTP only in this phase (events come in Phase 2).

**Tasks**
1. inventory-service: Flyway tables `slot(id, capacity, available, version)` and `slot_hold(reservation_id PK, slot_id, status, expires_at)`.
2. Endpoints: `POST /slots` (create with capacity), `GET /slots/{id}`, `POST /slots/{id}/hold` (body: reservationId), `POST /slots/{id}/release`.
3. Implement hold **twice**, selected by `demo.naive.last-slot-race`:
   - NAIVE: read `available`, check in Java, write `available - 1`.
   - FIXED: single conditional `UPDATE ... WHERE available > 0`, check rows affected, insert `slot_hold` in the same transaction. Duplicate hold for the same reservationId must be a no-op (PK).
   - Also add a clearly-labelled EXPERIMENT variant using a Redis lock (`SET NX PX`) around the naive code, plus a test that shows it still fails when the lock TTL expires while the holder is artificially paused.
4. Testcontainers concurrency tests on real Postgres: capacity 1 with 200 threads gives exactly 1 winner (fixed) and more than 1 (naive, asserts the bug exists); capacity N gives exactly N winners.
5. `make demo-last-slot-race`: runs naive then fixed and prints oversold counts.
6. k6 script `loadtest/last-slot-race.js` + saved results into `docs/results/results.md` (real numbers only; mark `NOT RUN` if not run).
7. Write `docs/adr/0002-conditional-update-over-locks.md`.

**Do not:** add Kafka, Redis features beyond the lock experiment, or other services.

**Definition of Done:** per `CLAUDE.md`. `docs/phase-1-notes.md` must explain, in plain language, why the Redis lock is not enough and why the conditional UPDATE is.
