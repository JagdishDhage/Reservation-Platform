# ADR 0002: Protect capacity with one conditional UPDATE, not with locks

- Status: Accepted
- Date: 2026-12-26
- Phase: 1 (failure mode 4, last-slot race)

## Context

A slot has `capacity` seats. Many requests can try to take the last seat at the same moment.
Exactly `capacity` of them may succeed; selling one seat more is the bug this phase prevents.
CLAUDE.md rule 5 requires one conditional SQL statement, with rows affected checked.

The naive code reads `available`, checks it in Java, then writes `available - 1`. Between the
read and the write, other requests read the same value. Measured on real Postgres 16 with 200
concurrent requests (see `docs/results/results.md`), it oversold a capacity-1 slot by up to 6
seats, and a capacity-10 slot by over 150.

## Decision

Take a seat with one statement and treat "rows affected" as the answer:

```sql
UPDATE slot SET available = available - 1, version = version + 1
WHERE id = :slotId AND available > 0;      -- 1 row = you got a seat, 0 rows = sold out
```

In the same transaction, insert the `slot_hold` row first with
`ON CONFLICT (reservation_id) DO NOTHING`. If that inserts 0 rows, the reservation already holds
a seat, so return `ALREADY_HELD` and change nothing. If the UPDATE then affects 0 rows, roll back
(removing the hold row) and return `NO_SLOT`.

Why this is correct: Postgres takes a row lock for the duration of the UPDATE. Concurrent UPDATEs
of the same row queue behind it. When a queued UPDATE gets its turn, Postgres re-evaluates
`available > 0` against the newest committed row (READ COMMITTED re-check). So the check and the
decrement are one indivisible step, and no request can act on a stale value.

## Alternatives rejected

| Option | Why not |
|---|---|
| Read, check in Java, write (naive) | Lost updates: every racer writes the same stale value. Kept behind `demo.naive.last-slot-race` to prove the bug. |
| `@Transactional` around the naive code | Already the case in the naive strategy. READ COMMITTED does not invalidate an earlier read, so it still oversells. |
| `SELECT ... FOR UPDATE`, then UPDATE | Correct, but holds a row lock across a database round-trip and Java code. Longer lock hold means lower throughput, and it relies on every code path remembering `FOR UPDATE`. |
| Optimistic locking (`WHERE version = ?`, retry on 0 rows) | Correct, but under heavy contention almost every attempt fails and retries: 200 requests for one row cause a retry storm. The conditional UPDATE needs no retry. |
| SERIALIZABLE isolation | Correct, but turns contention into serialization failures that the application must retry, with the same retry storm problem. |
| Redis lock (`SET key token NX PX ttl`) around the naive code | Not safe. The lock has a TTL. If the holder pauses (GC, slow I/O) longer than the TTL, the lock expires and a second request enters. Both read `available = 1`, and the slot is oversold. Measured: 2 holds on a capacity-1 slot (`RedisLockExperimentTest`). Without a TTL, a crashed holder blocks the slot forever. |
| Redis lock + fencing token | The fix for the TTL problem is a fencing token checked by the database on every write. That check is a conditional write in the database, which is this decision with an extra system in front. |

## Consequences

- Correctness depends only on Postgres, the source of truth (CLAUDE.md rule 1). Redis can be down
  without any effect on capacity.
- A hot slot serializes on one row lock. Each holder keeps it only for one short statement, so
  this is acceptable here. If one row ever became the bottleneck, the next step would be
  splitting capacity across rows (sharded counters), not adding a distributed lock.
- The hold row and the seat count change in one transaction, so the invariant
  `available + active holds = capacity` holds after any mix of holds and releases (tested).
- A Redis fast-path guard (Phase 4) may reject obviously-full requests early to save database
  work, but it never decides who gets a seat.
