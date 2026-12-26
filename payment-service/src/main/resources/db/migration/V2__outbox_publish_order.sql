-- Publish order must equal insert order. Ordering by created_at is NOT enough: Postgres now()
-- returns the TRANSACTION start time, so two events written in one transaction get the same
-- created_at, and a tie broken by the random UUID shuffles them (found by
-- OutboxAndInboxTest in Phase 2). An identity column increases with every insert.
--
-- Known limit: seq is assigned at insert, not at commit. Two concurrent transactions can commit
-- out of seq order. That is acceptable here because events of ONE reservation are written by
-- transactions that update the same reservation row, which serializes them.
ALTER TABLE outbox ADD COLUMN seq BIGINT GENERATED ALWAYS AS IDENTITY;

DROP INDEX outbox_unpublished_idx;
CREATE INDEX outbox_unpublished_idx ON outbox (seq) WHERE published_at IS NULL;
