# Phase 5: Resilience + DLQ (failure modes 7, 8)

---

Read `CLAUDE.md`, `docs/02-why.md` sections 11 and 12, and failure modes 7 and 8. Do ONLY Phase 5.

**Goal:** the system degrades gracefully instead of cascading, and bad messages never block a partition.

**Tasks**
1. **Poison message (mode 7):** naive consumer (infinite retry) behind `demo.naive.poison-message`. Fixed: bounded retries with backoff using `<topic>.retry`, then `<topic>.dlq` with the original payload, error and attempt count as headers. Consumer keeps going.
2. A `replay` CLI (or Spring Boot command runner) that republishes selected DLQ messages after a fix, with a dry-run flag.
3. Test: 100 good messages with 1 poison in the middle gives 100 processed and 1 in the DLQ; then replay after the fix succeeds. `make demo-poison-message`.
4. **Cascading failure (mode 8):** reservation calls inventory `GET /slots/{id}/availability` over HTTP before accepting a request. Naive: no timeout. Fixed with Resilience4j: 500 ms timeout, circuit breaker, bulkhead, fallback (documented choice in an ADR: 503 with `Retry-After` or accept and rely on the authoritative async hold).
5. Latency injection (a chaos switch in inventory or Toxiproxy): 5 s latency. k6 run shows gateway error rate and p99, naive vs fixed. The breaker visibly opens and recovers. `make demo-cascading-failure`.
6. Expose Resilience4j and DLQ metrics (breaker state, retries, DLQ depth).
7. Update `docs/results/results.md`.

**Definition of Done:** per `CLAUDE.md`. `docs/phase-5-notes.md` explains the difference between timeout, circuit breaker, bulkhead and retry, with one real example of each from this repo.
