# ADR 0007: Gateway trust boundary, and how each Redis job behaves when Redis is down

- Status: Accepted
- Date: 2026-12-27
- Phase: 4 (gateway, Redis, failure mode 6)

## Context

Phase 4 puts a gateway in front of inventory and reservation and gives Redis five jobs. Two
questions needed a decision that the code alone does not explain:

1. How do the services behind the gateway know who the user is, and why should they believe it?
2. When Redis is down, should each job let requests through (**fail open**) or refuse them
   (**fail closed**)? A wrong choice either takes the whole platform down with Redis or quietly
   gives away a security guarantee.

## Decision

### 1. The gateway is the only place that checks tokens

- The gateway verifies the JWT (signature, expiry, issuer, `typ=access`) and forwards the user as
  an `X-User-Id` header. It removes any `X-User-Id` the client sent first, so the header can only
  come from a verified token.
- The services trust `X-User-Id` without checking a token themselves. This is only safe because
  clients cannot reach them directly. Honest caveat: the local docker-compose file still
  publishes the services' ports (8081 to 8084) on localhost, because tests and demos call them
  directly. Anything deployed must expose only the gateway; in Kubernetes (Phase 7) the services
  get no public ingress. reservation-service
  refuses a body `userId` that differs from the header (403) and hides other users'
  reservations (404).
- Tokens are signed with **HS256** (one shared secret). Only the gateway issues and checks them,
  so a public/private key pair (RS256) would add key management for no benefit here. With
  several issuers or verifiers we would switch to RS256 and a JWKS endpoint.
- Access tokens live 15 minutes and are checked by signature only (no Redis lookup per request).
  Refresh tokens live 7 days, are **rotated** on every use, and can be revoked (denylist).
- The operator endpoint `POST /reservations/{id}/compensation/replay` is refused at the gateway
  (403 for every user). Operators call reservation-service directly from inside the network.

### 2. Fail open or fail closed, decided per Redis job

The rule: **fail open when Redis only protects or speeds things up; fail closed when Redis holds
the only copy of a security decision.** Postgres stays the truth for money, capacity and
reservation state (CLAUDE.md rule 1), so no job's failure can corrupt data.

| Redis job | Redis down | Why |
|---|---|---|
| 1. Rate limiting (gateway, Bucket4j) | fail **open**, warn log every 10 s | It protects capacity; refusing everyone during an outage is worse than serving everyone |
| 2. Slot cache (inventory) | **skipped**, read Postgres | A cache is an optimisation only |
| 3. Idempotency keys (reservation) | **skipped**, Postgres UNIQUE decides | The constraint already guarantees one reservation per key (ADR 0004) |
| 4. Refresh-token denylist (gateway) | fail **closed**: refresh answers 503 | Allowing it could accept a revoked token; access tokens keep working for up to 15 min |
| 5. Capacity guard (inventory) | **skipped**, the conditional UPDATE decides | It only rejects early; Postgres still holds the truth (ADR 0002) |

Supporting choices:
- Clients use Lettuce's `REJECT_COMMANDS` while disconnected and a 500 ms (gateway buckets:
  200 ms) timeout, so a Redis outage fails each call at once instead of making every request
  wait for a timeout.
- Redis is left out of every service's health check, so a Redis outage never marks a service
  DOWN or removes it from a load balancer.
- The gateway opens its Bucket4j connection lazily and waits 3 s between failed attempts, so it
  starts even when Redis is down.

## Consequences

- Measured (`make demo-redis-down`, `docs/results/results.md`): Redis stopped for 15 s in the
  middle of traffic. Result: no 5xx, zero 429s while Redis was down, refresh answered 503, one
  reservation per key, no leaked seats. Rate limiting came back 8.6 s after Redis restarted.
- During an outage there is **no rate limit**. A client that hammers the API at exactly that time
  is not slowed down. This is accepted for a demo platform. A production system would add a
  coarse per-instance in-memory limiter as a fallback.
- If Redis is **wiped** (not just down), revoked refresh tokens that have not expired become usable
  again. Rotation and a 7-day lifetime bound the window. Making revocation durable would mean a
  Postgres table, which this project does not need.

## Alternatives rejected

- **Services verify the JWT themselves** (each one a resource server): defence in depth, but
  every service then needs the secret and the token parsing. The gateway already is the only
  entry point here, so this adds code without changing what can happen.
- **Rate limiting fails closed**: one Redis restart would turn into a full outage of the API.
- **Denylist fails open**: during an outage, anyone holding a stolen, already-revoked refresh
  token could mint new tokens. That outcome is exactly what the denylist exists to prevent.
- **Reactive Spring Cloud Gateway**: Server WebMVC (servlet, virtual-thread friendly) keeps the
  same programming model as the other four services. This project does not need the reactive
  stack's extra throughput at the edge.
