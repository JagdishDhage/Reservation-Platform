# ADR 0005: An orchestrated saga, run by reservation-service

- Status: Accepted
- Date: 2026-12-26
- Phase: 3 (failure mode 5, saga compensation)

## Context

Booking takes three steps in three services: hold a seat (inventory), charge the fee (payment),
confirm (reservation). Each service has its own database, so the three steps cannot share one
transaction. When a later step fails, the earlier ones must be undone by a **compensating
action**: a failed charge must give the seat back.

Measured (`make demo-saga-compensation`, `docs/results/results.md`): with compensation switched
off, 1000 reservations at a 30% payment failure rate left 294 seats held by nobody.

There are two standard ways to run such a saga:
- **Choreography**: no one is in charge. Each service reacts to the others' events (inventory
  hears `PaymentFailed` and releases the seat on its own).
- **Orchestration**: one service owns the state machine and sends each next command.

## Decision

reservation-service orchestrates (CLAUDE.md, `docs/02-why.md` section 7):

1. **One state machine, one class.** `ReservationStateMachine` holds every legal
   `(status, trigger) -> status` move: 9 legal moves. Anything else is illegal. It is pure Java
   and tested exhaustively (56 pairs).
2. **Each step is one local transaction**, in `SagaOrchestrator`: inbox check, lock the
   reservation row (`SELECT ... FOR UPDATE`), ask the state machine, write the new status and the
   next command to the outbox. A late, duplicated or out-of-order answer is not legal in the
   current status, so it is ignored and counted (`saga.transition.ignored`).
3. **Other services only answer.** Inventory and payment never decide what comes next; they
   execute a request (`ReservationRequested`, `PaymentRequested`, `ReleaseSlot`) and report the
   outcome.
4. **The orchestrator owns compensation retries.** `PAYMENT_FAILED` sends `ReleaseSlot`. If no
   `SlotReleased` comes back in time, `CompensationRetrier` sends it again with exponential backoff
   (1 s, 2 s, 4 s, 8 s, 16 s by default). After 5 attempts the reservation moves to
   `COMPENSATION_FAILED` and the command is parked on `reservation.events.dlq` for a human to
   replay (`POST /reservations/{id}/compensation/replay`).
5. **Inventory keeps a safety net it controls alone:** a hold-expiry job releases unpaid holds
   past `expires_at` (TTL 10 min). It catches seats the saga could not release, whatever the
   reason. Confirmation marks a hold `CONFIRMED`, so expiry never touches a paid seat.

## Why orchestration here

| Concern | Orchestration (chosen) | Choreography |
|---|---|---|
| Where is the flow written down? | One class and one table (`ReservationStateMachine`) | Spread over every service's listeners; nobody holds the whole picture |
| Testing the flow | Unit test of the table, plus one service's integration tests | Needs every service running together |
| "Why is reservation X stuck?" | Read one row: its status and `compensation_attempts` | Correlate events across several services' logs |
| Retry and give-up policy | One place decides (the retrier) | Each service invents its own, or nobody does |
| Coupling | reservation knows every step; the others know nothing about each other | Each service knows which events of others to react to |

At five services the coordinator's extra knowledge is cheap, and being able to explain and test
the whole flow in one place matters more. This is a portfolio project the owner must defend in
interviews.

## Consequences and honest trade-offs

- **reservation-service is a single point of decision.** If it is down, sagas pause; they do not
  break. Answers wait in Kafka, and retries are rows in its database, so nothing is lost on a
  restart.
- **More messages.** Every step goes through the orchestrator (for example `PaymentFailed` ->
  reservation -> `ReleaseSlot` -> inventory) instead of inventory reacting to `PaymentFailed`
  directly. That is one extra hop, and it buys one place where the decision is visible.
- **Known race: paid after expiry.** If a hold expires before the payment answer arrives, the
  reservation becomes `EXPIRED`, and a late `PaymentSucceeded` is ignored and counted
  (`saga.paid.without.seat`), and logged as needing a refund. Inventory counts the mirror case
  (`inventory.confirm.hold.missing`). Refunds are not built: no phase asks for them, and the TTL
  (10 min) is far longer than a saga takes (under 10 s for 1000 reservations in the demo).
- **`COMPENSATION_FAILED` needs a human.** That is deliberate: after bounded retries, keeping on
  retrying silently would hide a broken inventory. The expiry job still frees the seat within the
  TTL, so the leak is bounded even if nobody replays.
