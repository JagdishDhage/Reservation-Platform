# ADR 0001: Maven monorepo, Java 25, Spring Boot 4.1

- Status: Accepted
- Date: 2026-12-24
- Phase: 0

## Context

Five services and one shared library have to be built, versioned and tested together by one
developer. CLAUDE.md asks for Java 25 and Spring Boot 4.1 (the same stack as the owner's
other project), with a fallback to Boot 3.5.x for the whole repo if a required library has no
Boot 4 support.

## Decision

1. **One Maven multi-module build.** The root `pom.xml` has `spring-boot-starter-parent` as
   its parent, and every module has the root as its parent. Library versions are therefore
   decided in one place, the Spring Boot BOM, and no module pins its own versions.
2. **Java 25 and Spring Boot 4.1.0.** Phase 0 checked the BOM: Boot 4.1.0 manages every library
   needed up to Phase 3, so no downgrade is needed.
   *Superseded in Phase 4 by ADR 0006:* the repo moved to Boot 4.2.1, because no Spring Cloud
   release targets Boot 4.1. The table below is the Phase 0 state.

   | Library | Version from Boot 4.1.0 BOM | Used from |
   |---|---|---|
   | Spring Framework | 7.0.8 | Phase 0 |
   | Testcontainers | 2.0.5 | Phase 0 |
   | Flyway | 12.4.0 | Phase 0 |
   | PostgreSQL JDBC | 42.7.11 | Phase 0 |
   | Jackson | 3.1.4 (`tools.jackson`) | Phase 0 (`common`) |
   | Spring Kafka | 4.1.0 | Phase 2 |
   | Lettuce | 7.5.2 | Phase 4 |
   | Micrometer | 1.17.0 | Phase 6 |

3. **Plain JDBC (`JdbcClient`), not JPA.** The statements that matter in this project are
   hand-written SQL: the conditional `UPDATE ... WHERE available > 0` (Phase 1) and the outbox
   poller's `FOR UPDATE SKIP LOCKED` (Phase 2). With JPA they would be native queries anyway,
   and JPA adds hidden behaviour (dirty checking, flush order, lazy loading) that makes "what
   SQL ran, and when?" harder to answer in an interview.
4. **`common` is a plain Java library with no Spring dependency.** It holds only the event
   envelope (and, later, idempotency and outbox helpers). It contains no business logic, so no
   service is coupled to another service's domain.
   *Superseded in Phase 2 by ADR 0003:* the outbox and inbox helpers need Spring JDBC,
   Spring Kafka and Micrometer, so `common` now depends on them. It still has no business logic.
5. **The gateway's routing library is deferred to Phase 4.** Phase 0 builds the gateway as a
   plain Spring MVC app with Redis, which is all it owns.

## Open risk, checked in later phases

**Resilience4j (Phase 5) and Bucket4j (Phase 4) were not checked in Phase 0.** They are not in
the Boot BOM. Mitigation: both have plain-Java core modules (`resilience4j-circuitbreaker`,
`bucket4j-core`) that do not depend on Spring Boot at all, so a missing Boot 4 *starter* is not
a blocker by itself. If a needed library truly cannot run on Boot 4, the CLAUDE.md rule applies:
pin Boot 3.5.x for the whole repo and write ADR 0002.

## Consequences

- One `./mvnw verify` builds and tests everything. CI is one job.
- All services move to a new Boot version at the same time. That is fine at this size; it
  would not be at 50 services.
- Boot 4 split auto-configuration into separate modules, so some features need their own
  starter (`spring-boot-starter-flyway`, and `flyway-database-postgresql` since Flyway 10).
- Jackson 3 moved to the `tools.jackson` package and throws unchecked exceptions. Annotations
  still live in `com.fasterxml.jackson.annotation`.

## Alternatives rejected

- **A separate repo per service:** realistic for big teams, but pure overhead for one
  developer. Cross-cutting changes (like the envelope) would need coordinated releases.
- **Gradle:** works fine, but the owner's other project uses Maven, and the build is not where
  this project should spend its learning time.
- **Boot 3.5.x right away:** nothing in Phase 0 needed it. Downgrading early would throw away
  the "same stack as my other project" consistency for no reason.
