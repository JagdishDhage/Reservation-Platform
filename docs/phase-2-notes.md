# Phase 2 notes: events, outbox, inbox, idempotency (failure modes 1, 2, 3)

## What was built

1. `POST /reservations` (reservation-service) creates a `PENDING` reservation and returns 202. It needs an `Idempotency-Key` header.
2. The reservation and its `ReservationRequested` event are written in one DB transaction (the **outbox**). A poller publishes the event to Kafka.
3. inventory-service consumes the event, holds a seat with the Phase 1 conditional UPDATE, and answers `SlotHeld` or `SlotRejected` through its own outbox.
4. reservation-service consumes the answer and moves the reservation to `SLOT_HELD` or `REJECTED_NO_SLOT`.
5. Every consumer goes through the **inbox** (`processed_message`), so a duplicate event has no second effect. The outbox and inbox code is reusable and lives in `common`.

Words used below:
- **Outbox**: a table in the service's own DB holding events still waiting to be sent.
- **Inbox** / `processed_message`: a table of event ids this service has already handled.
- **Broker ack**: Kafka's reply meaning "I have stored your message".
- **At-least-once**: every message arrives, some maybe twice. The opposite trade, at-most-once, means none are duplicated but some are lost.

```mermaid
flowchart LR
    C[Client] -- "POST /reservations<br/>Idempotency-Key" --> R[reservation-service]
    R -- "1 txn: reservation + outbox row" --> RDB[(reservation DB)]
    RDB -. "poller: SKIP LOCKED" .-> RP[outbox publisher]
    RP -- "ReservationRequested<br/>key=reservationId" --> K1{{reservation.events}}
    K1 --> I[inventory-service]
    I -- "1 txn: processed_message + hold + outbox row" --> IDB[(inventory DB)]
    IDB -. poller .-> IP[outbox publisher]
    IP -- "SlotHeld / SlotRejected" --> K2{{inventory.events}}
    K2 --> R2[reservation-service listener]
    R2 -- "1 txn: processed_message + status update" --> RDB
```

End-to-end on the compose stack (`make up`, 2026-12-26): a capacity-1 slot and two
reservations. Within about 500 ms the first was `SLOT_HELD` and the second `REJECTED_NO_SLOT`;
the slot showed `available 0, activeHolds 1`.

## Results (real runs, details in `docs/results/results.md`)

| Demo | Naive | Fixed |
|---|---|---|
| `make demo-dual-write`: lost events out of 100 | 22 | 0 (20 harmless duplicates) |
| `make demo-double-submit`: reservations from 50 copies of one request | 50 | 1 (also 1 with Redis down) |
| `make demo-duplicate-delivery`: SlotHeld answers from 100 copies of one event | 100 | 1 |

## Outbox: sequence diagram

```mermaid
sequenceDiagram
    participant API as ReservationController
    participant DB as reservation DB
    participant P as OutboxPublisher (every 100 ms)
    participant K as Kafka
    API->>DB: BEGIN
    API->>DB: INSERT reservation (PENDING)
    API->>DB: INSERT outbox (envelope, published_at NULL)
    API->>DB: COMMIT
    API-->>API: return 202
    P->>DB: BEGIN; SELECT ... WHERE published_at IS NULL<br/>ORDER BY seq LIMIT 100 FOR UPDATE SKIP LOCKED
    P->>K: send each row (key = reservationId)
    K-->>P: ack
    P->>DB: UPDATE outbox SET published_at = now()
    P->>DB: COMMIT
```

## Inbox: sequence diagram

```mermaid
sequenceDiagram
    participant K as Kafka
    participant L as ReservationEventsListener (inventory)
    participant DB as inventory DB
    K->>L: ReservationRequested (eventId E)
    L->>DB: BEGIN
    L->>DB: INSERT processed_message (E) ON CONFLICT DO NOTHING
    alt 1 row inserted (first time)
        L->>DB: SAVEPOINT; conditional UPDATE slot; INSERT slot_hold
        L->>DB: INSERT outbox (SlotHeld or SlotRejected)
        L->>DB: COMMIT
    else 0 rows (already handled)
        L->>DB: COMMIT (nothing else)
    end
    L-->>K: commit offset
```

## What happens if the process dies at each line

**Naive creator** (`NaiveDualWriteReservationCreator`, `demo.naive.dual-write=true`):

| Dies after... | Result |
|---|---|
| before the commit | Nothing saved, nothing sent. Client gets an error and can retry. Fine. |
| the commit, before `kafka.send` | **Bug.** The reservation exists; the event never will. It stays `PENDING` forever. This is the demo's 22. |
| `send`, before the ack | The broker may or may not have it. The naive code cannot tell, and nothing retries. |

**Outbox creator** (`OutboxReservationCreator`):

| Dies after... | Result |
|---|---|
| inserting the reservation, before the commit | Both inserts roll back. Nothing exists. Client retries. |
| the commit | Both rows exist. Any publisher instance picks the outbox row up later, even after a restart. Nothing is lost. |

**Publisher** (`OutboxPublisher`):

| Dies after... | Result |
|---|---|
| `SELECT ... FOR UPDATE` | Transaction rolls back, the row locks are released, and the next poll takes the rows. |
| the broker ack, before the `published_at` commit | The whole batch's updates roll back. Every row in the batch, including those already acknowledged, is sent again with the same `eventId`. **Duplicate, not lost.** This is the demo's 20 copies. |
| the commit | Done. Not sent again. |

**Inbox consumer** (`IdempotentConsumer`):

| Dies after... | Result |
|---|---|
| inserting `processed_message`, before the commit | Rollback: the marker, the hold and the answer all disappear together. The offset was not committed, so Kafka redelivers, and the redelivery is applied as if it were the first. (Test: "crash before commit, then redelivered" gives 1.) |
| the commit, before the Kafka offset commit | Kafka redelivers. The marker is there: `ON CONFLICT DO NOTHING` inserts 0 rows, so the effect is skipped. |

What breaks if the marker is written in a *separate* transaction from the effect:
- Marker first, then a crash: the event counts as handled, but the effect never happened. **Lost.**
- Effect first, then a crash: the redelivery is not deduplicated. **Applied twice.**

Only "same transaction" has neither failure.

## Other non-obvious decisions

- **The hold runs in a NESTED transaction (a savepoint).** Inside the inbox transaction, a
  sold-out hold must roll back its own `slot_hold` insert. With plain `REQUIRED` it would join
  the inbox transaction, and its `setRollbackOnly()` would doom the WHOLE transaction: the
  marker and the `SlotRejected` answer would be lost too, and the reservation would never get
  an answer. `NESTED` rolls back to the savepoint only. Checked by switching it to `REQUIRED`:
  the sold-out and unknown-slot tests in `ReservationRequestedFlowTest` both failed (the
  listener threw `UnexpectedRollbackException`), and no `SlotRejected` was ever sent.
- **`ORDER BY seq`, not `created_at`.** Rows written in one transaction share `created_at`,
  because Postgres `now()` is the transaction start time. The ordering test caught this and the
  `seq` identity column fixed it. ADR 0003 explains the remaining limit.
- **Key = reservationId.** All events for one reservation go to one partition, so they are
  consumed in order. Different reservations run in parallel.
- **The status update is conditional too:** `UPDATE reservation SET status = :to WHERE id = :id AND status = :from`.
  A late or duplicate `SlotRejected` after `SlotHeld` changes nothing. The test sends 100
  duplicates plus a late rejection, and `version` stays at 1.
- **The naive consumer still holds only 1 seat**, because the Phase 1 `slot_hold` primary key
  blocks a second hold. The damage is the 100 `SlotHeld` answers; from Phase 3 on, each one
  would trigger a payment.
- **Redis down does not break idempotency.** Redis errors are caught; the Postgres `UNIQUE`
  on `idempotency_key` decides. See ADR 0004.

## Commands

```
make demo-dual-write          # naive vs outbox, 100 reservations with simulated crashes
make demo-double-submit       # 50 parallel requests with one Idempotency-Key
make demo-duplicate-delivery  # one event handled 100 times
make test                     # everything, including these failure modes as tests
```

Docker must be running; each demo starts its own Postgres, Redpanda and Redis (Testcontainers),
so `make up` is not needed. Each demo takes about a minute.

How to read the output:
- **dual-write**: the `LOST` column is the number of reservations whose event never reached
  Kafka. Naive is above 0; the outbox must be 0. "Duplicate copies" for the outbox is expected
  and harmless.
- **double-submit**: "reservations created" must be 1 for both AFTER rows. "Same response
  50/50" means every caller got the same reservation id back.
- **duplicate-delivery**: "SlotHeld events emitted" is what reservation-service would act on.
  Naive is 100; the inbox rows must be 1.

To try it on the running stack:
```
make up
curl -X POST localhost:8081/slots -H "Content-Type: application/json" -d "{\"capacity\":1}"
curl -i -X POST localhost:8082/reservations -H "Content-Type: application/json" -H "Idempotency-Key: k1" \
  -d "{\"userId\":\"<uuid>\",\"slotId\":\"<slot id>\",\"amountCents\":2500}"
curl localhost:8082/reservations/<id>      # PENDING, then SLOT_HELD within about a second
```
Naive modes on the stack: `DEMO_NAIVE_DUALWRITE=true` or `DEMO_NAIVE_DOUBLESUBMIT=true` before
`make up`.

## Interview questions

1. **What exactly is lost if the process dies between `save` and `send`?**
   The event. The row is committed, so the reservation exists, but nobody tells inventory. It
   stays `PENDING` forever, and nothing will retry because nothing remembers that a send was due.

2. **How does the outbox make it atomic, and what new problem does it create?**
   The event is a row in the same DB transaction as the reservation, so both exist or neither
   does. A separate poller sends it later. New problem: the poller can die after Kafka stored the
   message and before it marks it sent, so the message goes out twice. Delivery becomes
   at-least-once.

3. **Why must `processed_message` be in the same transaction as the effect?**
   Marker separate and first: a crash means "handled" but no effect, so the event is lost.
   Effect separate and first: a crash means the redelivery is applied again. In one
   transaction, both happen or neither does.

4. **Why is exactly-once delivery a myth but exactly-once effect achievable?**
   The sender can never know whether a message whose ack was lost arrived. To lose nothing it
   must resend, which means duplicates. But the receiver can remember event ids in the same
   transaction as the effect, so each event changes state once: at-least-once delivery plus an
   idempotent consumer.

5. **Two identical POSTs with the same Idempotency-Key arrive in the same millisecond. What happens?**
   Both try `SET NX` in Redis; exactly one wins and creates the reservation. The other sees
   `IN_PROGRESS` and waits for the stored response, then returns the same reservation. If Redis
   is down, both reach the insert; the `UNIQUE` constraint rejects the second, and it returns
   the first one's reservation. Measured: 50 copies gave 1 reservation, with and without Redis.
   (Why both layers: Redis is fast and lets copies wait, Postgres is the one that cannot forget.)
