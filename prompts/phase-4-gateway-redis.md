# Phase 4: Gateway + Redis (failure mode 6)

---

Read `CLAUDE.md`, `docs/01-architecture.md` (Redis section), `docs/02-why.md` sections 9 and 10, and failure mode 6. Do ONLY Phase 4.

**Goal:** a gateway in front of everything, and Redis doing its five jobs without ever becoming the source of truth.

**Tasks**
1. gateway (Spring Cloud Gateway): routes to services, validates JWT, starts the trace. A tiny `POST /auth/login` that issues demo access and refresh tokens (no user database needed; a fixed demo user list is fine).
2. **Rate limiting:** Bucket4j with the Redis backend; per-user strict limit and per-IP looser limit (shared NAT at venues). Returns 429 with `Retry-After`. Test it.
3. **Refresh-token denylist:** revoked `jti` stored with a TTL equal to the token expiry; logout and rotation use it.
4. **Cache-aside for `GET /slots/{id}`** in inventory: naive version (plain TTL) behind `demo.naive.cache-stampede`, then the fixed version: single-flight rebuild lock, TTL jitter, negative cache. Cache is invalidated or updated on hold, release and change.
5. **Fast-path capacity guard:** atomic Redis counter that rejects obviously-full requests early. It is reconciled from Postgres at startup and periodically. A test proves that if the counter is wrong (set it wrong on purpose), the final result is still correct because Postgres decides.
6. **Redis-down behavior:** document and test it. Kill Redis during a load run: the system stays correct (rate limiting fails open with a log line, cache skipped, idempotency falls back to the DB constraint, guard skipped). `make demo-redis-down`.
7. `make demo-cache-stampede`: expire a hot key under 1000 concurrent readers; print DB query count naive vs fixed. Update `docs/results/results.md`.

**Do not:** use Redis for money, capacity truth or reservation state.

**Definition of Done:** per `CLAUDE.md`. `docs/phase-4-notes.md` lists the five Redis jobs with "what happens if Redis is wiped" for each.
