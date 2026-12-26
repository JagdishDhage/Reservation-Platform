# ADR 0004: Idempotency-Key with Redis as the fast path and a Postgres UNIQUE constraint as the guarantee

- Status: Accepted
- Date: 2026-12-26
- Phase: 2 (failure mode 2: double submit)

## Context

Clients send the same request twice: a user double-clicks "Book", or a mobile client retries
after a timeout when the first request actually succeeded. Without protection, each copy
creates a reservation, and from Phase 3 on, each one charges the entry fee.

Measured (`make demo-double-submit`): 50 parallel `POST /reservations` with one key and no
protection created 50 reservations.

## Decision

`POST /reservations` requires an `Idempotency-Key` header (1 to 100 characters; a missing
header is a 400). `IdempotencyGuard` handles it in two layers:

1. **Redis, the fast path.** `SET idem:reservation:<key> IN_PROGRESS NX PX 30000`.
   - Won: this request does the work, then replaces the marker with the response JSON (TTL 24 h).
   - Lost, and the value is a stored response: return it immediately. This is a later retry.
   - Lost, and the value is `IN_PROGRESS`: a copy is running right now. Poll every 25 ms, for
     up to 5 s, until its response appears. If the marker disappears (the first request failed
     and freed the key), check Postgres; if there is no committed reservation, answer 409 so
     the client retries.
   - If the work throws, the winner deletes the marker so a retry can proceed.
2. **Postgres, the guarantee.** `reservation.idempotency_key` is `UNIQUE`. If Redis is down,
   was restarted, or evicted the key, two copies can both reach the insert. The second fails
   with a unique violation, and the guard returns the reservation the first one committed.
   Redis errors are caught and logged, and the request continues with Postgres alone.

Measured: 1 reservation from 50 parallel requests with Redis up, and 1 with Redis unreachable.
All 50 responses carried the same reservation id in both cases.

## Why both

| Layer alone | What goes wrong |
|---|---|
| Redis only | Redis is not durable here (CLAUDE.md rule 1). A restart or an eviction forgets the key, and the next retry creates a second reservation. |
| Postgres only | Correct, but every duplicate runs the full insert path and fails on the constraint. There is no "in progress" state, so a concurrent copy can only fail and look the result up; it cannot wait for the first copy's response. |
| Both | Redis absorbs the common case cheaply and gives concurrent copies a response to wait for. Postgres makes the rare case, Redis gone, still correct. |

## Alternatives rejected

| Option | Why not |
|---|---|
| A separate `idempotency_key` table in Postgres | Adds a write to every request for what one UNIQUE column on `reservation` already gives. A separate table becomes worth it when many endpoints need keys; for now one endpoint does. |
| Dedupe on (userId, slotId) | That is a business rule ("one reservation per user per slot"), not request idempotency. It would also block a legitimate second booking after a cancellation. |
| Client-side button disabling | Helps, but does nothing for network retries or other clients. A server must never trust it. |

## Known limits

- **Same key, different body.** The guard returns the first stored response and does not
  compare request bodies. A stricter version stores a hash of the body with the key and
  answers 422 on a mismatch. Not built: no phase asks for it, and the owner can explain the gap.
- **Waiting is bounded.** If the first copy takes longer than 5 s, the waiting copy answers
  from Postgres, or 409 if nothing is committed yet. The client retries with the same key and
  gets the stored answer.
- **`IN_PROGRESS` TTL (30 s).** If the winner dies without cleaning up, the key is blocked for
  up to 30 s. During that window waiting copies get 409 or, if the winner did commit, its
  reservation from Postgres.
