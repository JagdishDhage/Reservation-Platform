# Phase 2: Events, outbox, inbox, idempotency (failure modes 1, 2, 3)

---

Read `CLAUDE.md`, `docs/01-architecture.md`, `docs/02-why.md` sections 2 to 5, and failure modes 1, 2, 3 in `docs/03-failure-modes.md`. Do ONLY Phase 2.

**Goal:** reservation-service creates reservations and asks inventory for a slot, entirely through events, with no lost events and no duplicate effects.

**Tasks**
1. reservation-service: `reservation` table (status machine in `CLAUDE.md`, `idempotency_key UNIQUE`). `POST /reservations` returns 202 with the id. Statuses implemented now: `PENDING`, `SLOT_HELD`, `REJECTED_NO_SLOT`.
2. Outbox in `common`: a reusable outbox writer plus a poller (`FOR UPDATE SKIP LOCKED`, batch, mark sent after broker ack, metrics for lag). Use it in reservation and inventory.
3. Inbox in `common`: a reusable idempotent-consumer helper (insert `processed_message` and apply the effect in ONE transaction).
4. Flow: `ReservationRequested` (reservation -> inventory), inventory holds the slot using the Phase 1 fixed logic and emits `SlotHeld` or `SlotRejected`, reservation updates status.
5. **Failure mode 1 (dual write):** implement the NAIVE `save()` then `kafka.send()` behind `demo.naive.dual-write`, with a failpoint between them. Prove an event is lost. Then the outbox version: kill the app between commit and publish and show the event still arrives after restart.
6. **Failure mode 2 (double submit):** `Idempotency-Key` header on `POST /reservations`. Redis `SET NX` with `IN_PROGRESS` then stored response, plus the Postgres unique constraint as backstop. Naive flag for comparison. Test: 50 parallel requests, same key, exactly 1 reservation.
7. **Failure mode 3 (duplicate delivery):** naive consumer vs inbox consumer. Test: same event 100 times gives one effect; crash-before-commit gives one effect.
8. Make targets: `demo-dual-write`, `demo-double-submit`, `demo-duplicate-delivery`; each prints naive vs fixed numbers. Fill `docs/results/results.md`.
9. ADRs: outbox over 2PC; idempotency strategy (Redis + Postgres).

**Do not:** add payment, notifications, rate limiting, caching, or resilience features yet.

**Definition of Done:** per `CLAUDE.md`. `docs/phase-2-notes.md` must include the outbox and inbox sequence diagrams and the "what happens if the process dies at each line" walkthrough.
