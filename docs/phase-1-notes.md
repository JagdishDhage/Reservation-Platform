# Phase 1 notes: inventory and the last-slot race (failure mode 4)

## What was built

1. inventory-service now has `slot` and `slot_hold` tables and 4 endpoints: create, get, hold, release.
2. Hold is implemented three ways: **naive** (read, check in Java, write: oversells), **fixed** (one conditional UPDATE: never oversells), and a **Redis lock experiment** (works until the lock holder pauses).
3. Concurrency tests on real Postgres prove all three behaviours; `make demo-last-slot-race` prints them side by side.
4. A k6 script measures naive vs fixed over real HTTP: `make load-last-slot-race`.
5. ADR 0002 records why a conditional UPDATE beats every kind of lock here.

```mermaid
sequenceDiagram
  participant A as Request A
  participant B as Request B
  participant DB as Postgres (slot: available = 1)
  Note over A,DB: NAIVE: read, decide in Java, write
  A->>DB: SELECT available  (gets 1)
  B->>DB: SELECT available  (gets 1)
  A->>DB: UPDATE available = 0, INSERT hold
  B->>DB: UPDATE available = 0, INSERT hold
  Note over DB: 2 holds, 1 seat: OVERSOLD
  Note over A,DB: FIXED: decide and write in ONE statement
  A->>DB: UPDATE ... SET available = available - 1 WHERE available > 0
  B->>DB: same UPDATE (waits for A's row lock)
  DB-->>A: 1 row updated: HELD
  DB-->>B: re-checks available > 0 on the new row: 0 rows: NO_SLOT
```

## Results (real runs, details in `docs/results/results.md`)

| | Naive | Fixed |
|---|---|---|
| Capacity 1, 200 concurrent requests over HTTP (k6) | 3 winners (2 oversold) | 1 winner |
| 100 users hammering one slot for 20 s (k6) | 6,317 seats sold that do not exist | 0 |
| 12 rounds x 200 threads on real Postgres (demo) | 481 oversold | 0 |
| Redis lock, holder paused past the TTL | 2 holds on a 1-seat slot | (fix uses no lock) |

## Why the naive code oversells

The naive code does three separate steps: read `available`, check it in Java, write `available - 1`.
Between step 1 and step 3, other requests read the same number. Every one of them sees "1 seat
left", and every one writes `0`. Postgres does make B wait for A's row lock before B's UPDATE runs,
but B then writes the `0` it already computed. Nothing tells B that its earlier read is stale.

Two things that do NOT help, and that interviewers like to ask about:
- **It is already inside a transaction.** At Postgres' default isolation level (READ COMMITTED,
  meaning each statement sees data committed before that statement started), a transaction does
  not make an earlier read invalid. `@Transactional` is not a fix.
- **`CHECK (available >= 0)` never fires.** Every racer writes 0, never -1. The database looks
  perfectly healthy; the damage shows only as more `slot_hold` rows than seats.

## Why the conditional UPDATE is enough

```sql
UPDATE slot SET available = available - 1 WHERE id = ? AND available > 0
```
- The check (`available > 0`) and the change (`available - 1`) are one statement. Postgres locks the
  row while that statement runs, so there is no gap between check and change for anyone to slip into.
- If 200 requests arrive together, they queue on the row lock. When a waiting UPDATE gets the row,
  Postgres re-checks the WHERE clause against the newest committed value. So the 2nd request on a
  1-seat slot sees `available = 0` and updates 0 rows.
- "Rows affected" is the answer: 1 means you got a seat, 0 means sold out. The decision is made by
  the database, which is the source of truth. No Java code holds a lock.
- `available - 1` is relative to the current value, never a number computed from an old read.

**What breaks if you remove it:** go back to read-then-write and you oversell (measured above).
Remove `AND available > 0` and `available` goes negative, which the CHECK constraint turns into an
error for the last requests instead of a clean "sold out". Ignore rows affected and you tell the
customer "you got a seat" when you did not.

## Why a Redis lock is not enough (plain language)

The idea: before reading `available`, take a lock in Redis (`SET lock:slot:X <token> NX PX 2000`:
"set only if nobody else has it, delete automatically after 2 s"). Only one request at a time runs
the naive code. In the happy case it gives the right answer, which is why it is tempting (our test
`withNoPausesTheLockSerializesRequestsAndLooksCorrect` passes).

The problem is the **automatic delete after 2 s** (the TTL, "time to live"):
1. Request A takes the lock and reads `available = 1`.
2. A freezes: a long garbage-collection pause, a slow disk, a stalled network call. A does not know it is frozen.
3. The TTL runs out. Redis deletes the lock. It cannot know A is still working.
4. Request B takes the lock, reads `available = 1` (A has not written yet), takes the seat.
5. A wakes up, still believing it holds the lock, and also takes the seat. **Oversold.**

You cannot remove the TTL: if A crashed while holding a lock with no TTL, the slot would be locked
forever. You cannot make A "check the lock is still mine" before writing: the check and the write
are two steps, and A can freeze between them too.

The textbook fix is a **fencing token**: every lock grant gets an increasing number, and the
database rejects a write that carries an older number than one it has already seen. But that
rejection is a conditional write inside the database, which is exactly what the conditional
UPDATE already is, without Redis. The lock adds a second system that can fail, and protects nothing
the database does not already protect.

Our test `whenTheHolderPausesLongerThanTheTtlTwoRequestsWinTheLastSeat` reproduces this exactly:
TTL 200 ms, first holder paused 600 ms after its read, result: 2 holds on a 1-seat slot.

## Other non-obvious decisions

**The hold row is inserted BEFORE the seat is taken, with `ON CONFLICT (reservation_id) DO NOTHING`.**
Why: `reservation_id` is the primary key, so a retried hold (client timeout, broker redelivery later
in Phase 2) inserts 0 rows and we return `ALREADY_HELD` without taking a second seat. Doing it first
means a retry after the slot sold out still answers `ALREADY_HELD`, not `NO_SLOT`.
If the seat UPDATE then fails, we roll back, so the hold row disappears too.
If removed: retries take extra seats, or a customer who has a seat is told "sold out".

**Release uses `UPDATE slot_hold SET status = 'RELEASED' WHERE ... AND status = 'HELD'` and checks rows affected.**
Why: releasing twice must give the seat back once. The second call matches 0 rows and does nothing.
If removed: a retried release would increase `available` twice and create a seat out of nothing.

**`GET /slots/{id}` returns `activeHolds`.**
Why: it makes the invariant `available + activeHolds = capacity` checkable by anyone: tests, k6,
or a human with curl. If they do not add up, something oversold or leaked.

**All three strategies are always beans; a flag picks which one the API uses.**
Why: tests and the demo can run naive, fixed and lock side by side in one application, while the
running service uses exactly one. Setting both demo flags at once refuses to start.

**Redis health check is disabled in inventory.**
Why: only the lock experiment uses Redis. If Redis counted towards health, a Redis outage would
mark inventory DOWN and take all capacity offline, although the real hold path does not need Redis.

**The naive test retries up to 10 rounds.**
Why: a race is probabilistic. Both demo runs showed the first round (cold JVM) not overselling. A
test that sometimes fails is a flaky test, which the Definition of Done forbids. Retrying fresh
slots keeps the test honest ("the bug exists") and stable.

## Commands

```bash
make test                   # 36 tests, includes all the concurrency tests (Docker must be running)
make demo-last-slot-race    # self-contained: starts its own containers, prints the table below
make up                     # start the stack (needed for the k6 run)
make load-last-slot-race    # k6: restarts inventory in naive mode, measures, then fixed mode
```

How to read `make demo-last-slot-race`:

```
strategy                               capacity  round  winners  oversold  invariant: available + holds = capacity
BEFORE  naive read-then-write                 1      2        4         3  BROKEN (0 + 4 != 1)
AFTER   conditional UPDATE                    1      2        1         0  OK
EXPERIMENT redis lock, holder paused          1      1        2         1  BROKEN (0 + 2 != 1)
```
- `winners`: how many of the 200 calls were told "you got a seat".
- `oversold`: active holds minus capacity. Must be 0.
- `invariant`: `available + activeHolds` must equal `capacity`. BROKEN means seats were invented.
- The demo fails (non-zero exit) if the fixed strategy ever oversells.

How to read `make load-last-slot-race` (one block per mode; also saved under `loadtest/results/`):

```
=== k6 last-slot race, MODE=naive ===
last_seat  (capacity 1, 200 concurrent): winners=3  extra seats=2  p95=1074.2 ms
sustained  (100 VUs, 20 s):              extra seats=6317  throughput=352.6 req/s  p50=280.3 ms ...
```
- `extra seats` = seats handed out that do not exist. Naive: above 0. Fixed: always 0.
- Compare latency on the `sustained` line. The `last_seat` p95 includes the cold start, because the
  target restarts inventory just before each run.
- To try a mode by hand: set `DEMO_NAIVE_LASTSLOTRACE=true` before `docker compose up` (Spring maps
  it to `demo.naive.last-slot-race`).

## Interview questions

1. **Walk through exactly how two requests oversell the last slot in the naive code.**
   Both SELECT `available` and get 1. Both decide in Java there is a seat. A writes `available = 0`
   and inserts a hold. B waits for A's row lock, then also writes 0 (the value it computed earlier)
   and inserts a hold. Two holds, one seat, and no constraint fails.

2. **Why does `UPDATE ... WHERE available > 0` fix it? What does "rows affected = 1" mean?**
   Check and decrement happen in one statement under the row lock, and a waiting UPDATE re-checks
   the WHERE clause against the latest committed row. 1 row affected = this request took a seat;
   0 = the condition was false (sold out), so nothing changed.

3. **Why is a Redis lock not enough?**
   The lock expires after its TTL. If the holder pauses longer than that (GC, slow I/O), a second
   request gets the lock while the first is still inside, and both take the last seat. Fixing that
   needs a fencing token checked by the database, and then the database is doing the protecting.

4. **Why not `SELECT ... FOR UPDATE`?**
   It is correct, but it holds a row lock across a round-trip and Java code, so the lock is held
   longer and throughput drops; and every code path must remember to use it. The single statement
   holds the lock only for that statement and needs no discipline from callers.

5. **The naive code runs inside `@Transactional`. Why does it still oversell?**
   Postgres defaults to READ COMMITTED: each statement sees what was committed before it started,
   but an earlier read is not invalidated when someone else commits. The transaction makes the
   writes atomic, not the read-decide-write sequence. You would need SERIALIZABLE (and retries) or,
   better, a single conditional statement.
