# 04: Explain-back (answer out loud, no notes)

Pass rule: you can answer each question in under 30 seconds in your own words. If not, ask Claude Code: "Explain <topic> with a diagram and one concrete failure example from this repo", then try again tomorrow.

## Phase 0
1. Why one database per service? What do you lose by doing it?
2. What lives in `common`, and why is it deliberately tiny?

## Phase 1: last-slot race
1. Walk through exactly how two requests oversell the last slot in the naive code.
2. Why does `UPDATE ... WHERE available > 0` fix it? What does "rows affected = 1" mean?
3. Why is a Redis lock not enough? (Say: lock expiry while the holder is paused, so two holders; needs fencing; DB already solves it.)
4. Why not `SELECT ... FOR UPDATE`?

## Phase 2: outbox, inbox, idempotency
1. Draw the dual-write problem. What exactly is lost if the process dies between `save` and `send`?
2. How does the outbox make it atomic? What new problem does it create? (Duplicates, at-least-once.)
3. What does `processed_message` do, and why must it be in the same transaction as the effect?
4. Why is "exactly-once delivery" a myth but "exactly-once effect" achievable?
5. Two identical POSTs arrive at the same millisecond with the same Idempotency-Key. What happens?
6. Why both Redis and the Postgres unique constraint for idempotency?

## Phase 3: saga
1. Why can't you use one transaction for reserve + pay + confirm?
2. Orchestration vs choreography: which did you pick and why? What is the downside?
3. Payment fails: list every step until the slot is available again.
4. What if the release itself fails forever? What state is the reservation in? How is it fixed?
5. State the invariant you test and why it matters.

## Phase 4: Redis
1. List the five jobs Redis does here. Which would corrupt data if Redis were wiped? (None, by design.)
2. What is a cache stampede? Three techniques to prevent it.
3. Why is the capacity guard allowed to be wrong, and what stops a wrong guard from overselling?
4. Why rate limit per user AND per IP? (Shared NAT at venues.)

## Phase 5: resilience
1. Poison message: what happens in the naive consumer and in yours?
2. Difference between timeout, retry, circuit breaker and bulkhead. One sentence each.
3. Inventory becomes 5 s slow. What happens in the naive system, step by step? In yours?
4. Why can retries make an outage worse? (Retry storms; need backoff, jitter, limits.)

## Phase 6: observability
1. Traces vs metrics vs logs: when do you use each?
2. How does a trace survive the hop through Kafka and the outbox?
3. Walk me through finding the slow service in the drill.

## Phase 7: Kubernetes
1. What are readiness vs liveness probes? What breaks if readiness is wrong during a rolling update?
2. You kill a pod mid-saga. Why does the reservation still complete?
3. What exactly runs on AWS, and why not all of it? (Memory limits of free tier. Be honest.)

## Whole project (the big ones)
1. "Would you build this as microservices in real life?" (No. Modular monolith first. This project teaches the failure modes.)
2. "What is the hardest bug this project taught you?"
3. "What would you change to handle 100x traffic?" (Partition by slot, read replicas for availability reads, schema registry, Debezium CDC instead of a polling outbox, autoscaling, backpressure.)
4. "What does your system NOT handle?" (Pick two real limitations from your README and say them without being asked.)
5. Connect it to your real work: "I found the same class of issue in BotLeague: connection held across a slow call, optimistic-lock contention, N+1. Here, the same discipline applied across services."
