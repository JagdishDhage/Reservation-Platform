# Phase 3 notes: payment, saga and compensation (failure mode 5)

## What was built

1. payment-service charges a fake provider with chaos switches (`FAIL_RATE`, `LATENCY_MS`, `FAIL_FIRST_N`) and answers `PaymentSucceeded` or `PaymentFailed`. It charges at most once per reservation.
2. reservation-service is the saga **orchestrator**: one state machine class decides every next step.
3. A failed payment triggers **compensation**: `ReleaseSlot`, retried with exponential backoff, then `COMPENSATION_FAILED` plus a record on the DLQ.
4. inventory releases seats on command, makes paid holds permanent, and runs a **hold-expiry job** as a safety net.
5. Two invariant tests run in `make test`, and a 1000-reservation chaos run works on the real stack.

Words used below:
- **Saga**: a long business action made of several local transactions, one per service, with an undo step (compensation) for each.
- **Compensation**: the undo step. Here: give the seat back after a failed payment.
- **Orchestrator**: the one service that decides what happens next (here reservation-service).
- **Terminal state**: a status the saga will not leave on its own.
- **DLQ (dead-letter queue)**: a topic where messages that could not be handled are parked for a human.
- **Invariant**: a statement that must be true at every moment, such as `available + held seats = capacity`.

```mermaid
sequenceDiagram
    participant R as reservation (orchestrator)
    participant I as inventory
    participant P as payment
    R->>I: ReservationRequested
    I-->>R: SlotHeld (or SlotRejected -> REJECTED_NO_SLOT)
    R->>P: PaymentRequested
    alt payment approved
        P-->>R: PaymentSucceeded
        R->>I: ReservationConfirmed (hold becomes CONFIRMED)
    else payment declined (compensation)
        P-->>R: PaymentFailed
        R->>I: ReleaseSlot (retried with backoff until answered)
        I-->>R: SlotReleased
        R->>R: CANCELLED, emits ReservationCancelled
    end
```

Every arrow is an event through the outbox (sender) and the inbox (receiver), as built in Phase 2.

## Results (real runs, details in `docs/results/results.md`)

| `make demo-saga-compensation`, 1000 reservations, 30% payment failures | Naive | Fixed |
|---|---|---|
| leaked seats (held, owned by nobody) | 294 | 0 |
| capacity invariant violations | 0 (274 samples) | 0 (312 samples) |
| reservations not terminal at the end | 294 (`PAYMENT_FAILED`) | 0 |

The invariant held in both runs. It proves no seat was invented or lost, but not that every
held seat has an owner. That is why "leaked seats" is measured separately.

## The full state machine

```mermaid
stateDiagram-v2
    [*] --> PENDING: POST /reservations
    PENDING --> SLOT_HELD: SlotHeld / send PaymentRequested
    PENDING --> REJECTED_NO_SLOT: SlotRejected / send ReservationCancelled
    SLOT_HELD --> CONFIRMED: PaymentSucceeded / send ReservationConfirmed
    SLOT_HELD --> PAYMENT_FAILED: PaymentFailed / send ReleaseSlot
    SLOT_HELD --> EXPIRED: SlotReleased (hold timed out) / send ReservationCancelled
    PAYMENT_FAILED --> PAYMENT_FAILED: no answer in time / send ReleaseSlot again (backoff)
    PAYMENT_FAILED --> CANCELLED: SlotReleased / send ReservationCancelled
    PAYMENT_FAILED --> COMPENSATION_FAILED: attempts used up / park ReleaseSlot on the DLQ
    COMPENSATION_FAILED --> PAYMENT_FAILED: operator replay / send ReleaseSlot
    COMPENSATION_FAILED --> CANCELLED: late SlotReleased (e.g. expiry) / send ReservationCancelled
    CONFIRMED --> [*]
    REJECTED_NO_SLOT --> [*]
    CANCELLED --> [*]
    EXPIRED --> [*]
```

Terminal: `CONFIRMED`, `REJECTED_NO_SLOT`, `CANCELLED`, `EXPIRED`, and `COMPENSATION_FAILED`.
`COMPENSATION_FAILED` is terminal for the saga but waits for a human. The retry self-loop is
the retrier, not an event: it does not change the status, only `compensation_attempts`. Every
pair not drawn above is illegal; `ReservationStateMachineTest` checks all 56 pairs.

## Every event: who emits it, who consumes it

| Event | Topic | Emitted by | Consumed by | Effect |
|---|---|---|---|---|
| `ReservationRequested` | reservation.events | reservation (POST) | inventory | try to hold a seat |
| `SlotHeld` | inventory.events | inventory | reservation | `SLOT_HELD`, send `PaymentRequested` |
| `SlotRejected` | inventory.events | inventory | reservation | `REJECTED_NO_SLOT` |
| `PaymentRequested` | reservation.events | reservation | payment | charge once |
| `PaymentSucceeded` | payment.events | payment | reservation | `CONFIRMED` |
| `PaymentFailed` | payment.events | payment | reservation | `PAYMENT_FAILED`, send `ReleaseSlot` |
| `ReleaseSlot` (command) | reservation.events | reservation (and its retrier) | inventory | give the seat back |
| `ReleaseSlot` (parked) | reservation.events.dlq | reservation, when retries run out | a human (replay endpoint) | none until replayed |
| `SlotReleased` | inventory.events | inventory (compensation or expiry job) | reservation | `CANCELLED`, or `EXPIRED` if it was still `SLOT_HELD` |
| `ReservationConfirmed` | reservation.events | reservation | inventory (notification in a later phase) | hold becomes `CONFIRMED` |
| `ReservationCancelled` | reservation.events | reservation | nobody yet (notification in a later phase) | final fact for every unhappy ending |

All are keyed by reservationId, so one reservation's events stay in order on one partition.
`ReleaseSlot` is the only command not in CLAUDE.md's event list. The Phase 3 prompt and
`docs/01-architecture.md` name it, and a command ("do this") reads differently from a fact
("this happened").

## Why each non-obvious decision, and what breaks without it

- **One state machine class.** Every status change goes through
  `ReservationStateMachine.next(status, trigger)`. Without it, each listener would decide on its
  own, and a late `SlotRejected` could overwrite `CONFIRMED`. The table makes the whole flow
  readable in nine lines.
- **Lock the reservation row (`SELECT ... FOR UPDATE`) before deciding.** The Kafka consumer and
  the compensation retrier can touch the same reservation at the same time. Without the lock,
  both could read `PAYMENT_FAILED`, and one could send `ReleaseSlot` while the other moves the
  row to `COMPENSATION_FAILED`.
- **The orchestrator retries compensation, not inventory's consumer.** Only the orchestrator can
  see that the answer never came, whether the command was lost, inventory was down, or Kafka gave
  up redelivering it. Waiting for `SlotReleased` and asking again covers all three. Remove the
  retrier and `SagaFlowTest`'s forced-failure test stays `PAYMENT_FAILED` forever.
- **Exponential backoff, then stop.** Retrying a broken service in a tight loop slows its
  recovery; retrying forever hides the problem. Defaults: 5 attempts, waits of 1, 2, 4, 8 and
  16 s (about 31 s in total; 32 s measured on the stack). Then `COMPENSATION_FAILED` and a DLQ
  record, which is loud and visible.
- **Release is idempotent, and always answers.** `UPDATE slot_hold ... WHERE status = 'HELD'`
  gives a seat back at most once, however many `ReleaseSlot` commands arrive (retries carry new
  eventIds, so the inbox cannot catch them). It still answers `SlotReleased(released=false)` so
  the orchestrator can finish.
- **Hold status `CONFIRMED`.** The expiry job releases `HELD` rows past `expires_at`. Without a
  separate status for paid holds, it would give away seats people paid for.
  `aConfirmedHoldIsNeverReleasedByExpiry` checks this.
- **The expiry job is a safety net, not the fix.** It frees any stuck seat (gave-up compensation,
  lost answer, bug) within the TTL, using `FOR UPDATE SKIP LOCKED` and the same conditional
  UPDATE as compensation, so the two can never both return the same seat. But with a 10-minute
  TTL, a tournament could look sold out for 10 minutes. Compensation does it in milliseconds.
- **Payment charges at most once, in three layers:** the inbox (same event), the existing payment
  row (new event, same reservation: repeat the outcome, do not charge), and
  `payment.reservation_id UNIQUE` plus the provider's idempotency key (two such events racing).
  Remove the second layer and an orchestrator retry would charge twice.
- **Two invariant tests instead of one.** Each service's test classpath holds only that service,
  so `CapacityInvariantTest` runs the real inventory code with a fake orchestrator, and
  `SagaInvariantTest` runs the real orchestrator with fake inventory and payment. The chaos run
  joins the real three on the compose stack. Each test also asserts that the failure paths really
  ran (seats returned by compensation and by expiry, dropped releases, replays), so a test that
  silently only took the happy path would fail.

Known limits, stated honestly:
- **Paid after expiry.** If a hold expires before the payment answer arrives, the reservation is
  `EXPIRED` and a late `PaymentSucceeded` is ignored. It is logged as needing a refund and counted
  in `saga.paid.without.seat`. Refunds are not built.
- **Provider called inside the DB transaction.** A slow provider (`LATENCY_MS`) holds a database
  connection for that long. A real integration records `PENDING`, commits, calls the provider,
  then records the outcome, with the provider's idempotency key making a crash in between safe.
- **The replay endpoint has no auth yet.** The gateway adds auth in Phase 4.

## Commands

```
make test                      # includes both invariant tests and the forced-failure test
make demo-saga-compensation    # builds, restarts the stack with FAIL_RATE=0.3, naive then fixed
```

The chaos run needs Docker. It builds the jars, restarts the stack twice and runs both modes;
each run settled in under 10 s (8.6 s naive, 9.5 s fixed). It leaves the stack running, in fixed mode with `FAIL_RATE=0.3`; `make down` stops it.

How to read the output:
- **Final status counts**: lines marked "(not terminal)" must be 0 in the fixed run. In the naive
  run `PAYMENT_FAILED` stays high: nobody releases those seats.
- **Capacity invariant**: "0 violations" in both runs. Seats are never created or lost, even in
  naive mode.
- **LEAKED SEATS** = `activeHolds - confirmed`: held seats nobody owns. This is the number that
  separates naive (about 30% of the slot) from fixed (0).

Forcing a compensation failure on the stack, by hand (Git Bash):
```
FAIL_RATE=1 INVENTORY_CHAOS_RELEASEFAILRATE=1 docker compose -f infra/docker-compose.yml up -d --wait inventory-service payment-service
# create a slot and a reservation (as in phase-2-notes), then poll GET /reservations/<id>:
#   SLOT_HELD -> PAYMENT_FAILED -> about 31 s later COMPENSATION_FAILED
docker compose -f infra/docker-compose.yml exec redpanda rpk topic consume reservation.events.dlq -n 1
INVENTORY_CHAOS_RELEASEFAILRATE=0 docker compose -f infra/docker-compose.yml up -d --wait inventory-service
curl -X POST localhost:8082/reservations/<id>/compensation/replay   # -> PAYMENT_FAILED, then CANCELLED
```

## Interview questions

1. **Why can't you use one transaction for reserve + pay + confirm?**
   Each service owns its own database, and the payment provider is an outside system. No
   transaction spans them. A distributed transaction (2PC) would lock seats while waiting on a
   card network, and the provider does not take part anyway. So each step commits locally, and
   a failure is undone by a compensating step.

2. **Orchestration or choreography? Why, and what is the downside?**
   Orchestration: reservation-service owns one state machine and sends every next command. The
   flow lives in one class, is unit-testable, and a stuck reservation can be debugged by reading
   one row. The downside: reservation knows every step and is a single point of decision. If it
   is down, sagas pause; they do not break, because answers wait in Kafka.

3. **Payment fails: list every step until the seat is available again.**
   Payment commits `FAILED` and an outbox row. Its publisher sends `PaymentFailed`. reservation
   (inbox, row lock) moves to `PAYMENT_FAILED` and writes `ReleaseSlot` plus the retry schedule in
   one transaction. Its publisher sends `ReleaseSlot`. Inventory (inbox) runs
   `UPDATE slot_hold SET status = 'RELEASED' WHERE ... AND status = 'HELD'`, then
   `available + 1`, and writes `SlotReleased`, all in one transaction. The seat is now free.
   reservation receives `SlotReleased`, moves to `CANCELLED`, stops the retries and emits
   `ReservationCancelled`.

4. **What if the release itself fails forever?**
   The retrier resends `ReleaseSlot` with backoff (1, 2, 4, 8, 16 s). After 5 attempts the
   reservation is `COMPENSATION_FAILED`, and the command is parked on `reservation.events.dlq`
   (an alert in a real system). Once inventory is fixed, an operator replays it with
   `POST /reservations/{id}/compensation/replay`. Meanwhile the hold-expiry job frees the seat
   within 10 minutes anyway, and that late `SlotReleased` also closes the reservation as
   `CANCELLED`.

5. **What invariant do you test, and why does it matter?**
   Per slot, at every moment, `available + holds that take a seat = capacity`. Plus at the end:
   every taken seat belongs to a confirmed reservation, and every reservation is in exactly one
   terminal state with exactly one final event. The first catches seats invented or lost by a
   bug. The second catches leaks. The naive run kept the first (0 violations) and failed the
   second (294 leaked seats), which is why both are needed.
