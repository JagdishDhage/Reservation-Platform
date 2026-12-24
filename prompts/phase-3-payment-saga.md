# Phase 3: Payment + saga + compensation (failure mode 5)

---

Read `CLAUDE.md`, `docs/01-architecture.md`, `docs/02-why.md` sections 7 and 8, and failure mode 5. Do ONLY Phase 3.

**Goal:** complete the booking flow end to end, including failure and compensation, with an invariant that is tested continuously.

**Tasks**
1. payment-service: `payment(id, reservation_id UNIQUE, status, amount, provider_ref)`. A fake provider with chaos switches by env/config: `FAIL_RATE` (0 to 1), `LATENCY_MS`, `FAIL_FIRST_N`. Consumes `PaymentRequested`, emits `PaymentSucceeded` or `PaymentFailed`. Idempotent (inbox + unique reservation_id).
2. reservation-service becomes the orchestrator: add statuses `CONFIRMED`, `PAYMENT_FAILED`, `CANCELLED`, `COMPENSATION_FAILED`, `EXPIRED`. Transitions are explicit in ONE state-machine class, with illegal transitions rejected and tested.
3. inventory-service: handle `ReleaseSlot` (idempotent), emit `SlotReleased`. Add a scheduled **hold-expiry job** (releases holds past `expires_at`) as a safety net.
4. Compensation retry: bounded retries with exponential backoff, then `COMPENSATION_FAILED` + DLQ record. A test forces release to fail and verifies the end state.
5. **Invariant test** (the most important test in the repo): under random failures, at all times `available + count(active holds) = capacity` per slot, and every reservation ends in exactly one terminal state.
6. Chaos run: `make demo-saga-compensation` runs 1000 reservations with 30% payment failures, prints terminal-state counts and the invariant result. Naive flag (`demo.naive.saga-compensation`) skips compensation to show leaked capacity.
7. Update `docs/results/results.md`. ADR: orchestration over choreography.

**Do not:** add notifications, Redis features, or resilience patterns yet.

**Definition of Done:** per `CLAUDE.md`. `docs/phase-3-notes.md` includes the full state diagram (Mermaid) and a table of every event, who emits it and who consumes it.
