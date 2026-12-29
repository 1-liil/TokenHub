-- ============================================================================
-- V0.7.1  Reliability hardening for RabbitMQ + Transactional Outbox
-- Apply after tokenhub-v07-outbox.sql. Additive only: no column is dropped and no
-- row is rewritten, so an existing V0.7 database can be upgraded in place.
--
-- This file exists because a reliability audit of the V0.7 implementation found
-- three holes that are cheaper to close with a column than with prose:
--
--   1) lease_epoch      the SENT/FAILED/PENDING writes verified lease_owner, which
--                       is per PROCESS, not per CLAIM. One process that loses its
--                       lease and later reclaims the same row has the same owner, so
--                       a stale attempt could still satisfy the WHERE clause. A
--                       monotonically increasing epoch identifies the claim itself.
--
--   2) dedupe_key       token_dead_letter had no uniqueness at all, so a redelivery
--                       of an already recorded dead letter produced a second row.
--                       "At most one OPEN row per event" is exactly expressible as a
--                       unique index over a column that is NULL unless state='NEW'.
--
--   3) drained_at       the rollback guard needs to distinguish "PAID because the
--                       grant is in flight" from "PAID and deliberately drained by
--                       an operator before downgrading". Without a marker the two
--                       are indistinguishable and the guard would have to be weak.
-- ============================================================================

-- ---------------------------------------------------------------------------
-- 1) Fencing token for the delivery lease
--
--    lease_epoch is incremented by every claim AND by every recovery sweep. That
--    makes it strictly increasing per row, which is all a fence needs: a writer
--    that captured epoch=7 can never again satisfy "AND lease_epoch=7" once anyone
--    else has claimed or recovered the row.
--
--    BIGINT UNSIGNED: attempts is an INT and a pathological row could be claimed
--    more than 2^31 times only if the cap were misconfigured, but the epoch is also
--    bumped by the sweep, which runs every second. UNSIGNED BIGINT removes the
--    question.
--
--    Added at the END of the table on purpose: MySQL 8.0 can do this as
--    ALGORITHM=INSTANT, i.e. a metadata-only change, whereas inserting a column in
--    the middle forces a table rebuild.
-- ---------------------------------------------------------------------------
ALTER TABLE token_outbox
  ADD COLUMN lease_epoch BIGINT UNSIGNED NOT NULL DEFAULT 0 AFTER sent_at;

-- Every claim/recovery already filters on state and lease_until; the epoch rides
-- along in the same statement, so no new index is required. What IS required is that
-- the sweep can find expired leases without scanning SENDING rows that are healthy,
-- which ix_lease already covers.

-- ---------------------------------------------------------------------------
-- 2) At most one OPEN dead letter per event
--
--    dedupe_key is event_id while the row is NEW and NULL once it is REPLAYED
--    (or anything else). A UNIQUE index treats NULLs as distinct, so:
--
--      * two concurrent inserts for the same event in state NEW collide -> one row;
--      * after an operator replays it, the slot is free again, so a fresh failure of
--        the same event is recorded as a new piece of evidence rather than being
--        silently swallowed.
--
--    That is the semantics the original design wanted ("a message can be replayed,
--    fail differently, and be dead-lettered again") without the duplicate-row side
--    effect that came with having no constraint at all.
--
--    A STORED generated column cannot be added INSTANTly (the values must be
--    materialised), so this one ALTER rebuilds a table that normally holds tens of
--    rows. Acceptable; documented so nobody is surprised by the lock on a system
--    where the DLQ somehow grew large.
-- ---------------------------------------------------------------------------
ALTER TABLE token_dead_letter
  ADD COLUMN dedupe_key VARCHAR(36)
      GENERATED ALWAYS AS (IF(state = 'NEW', event_id, NULL)) STORED,
  ADD UNIQUE KEY uq_open_event (dedupe_key);

-- ---------------------------------------------------------------------------
-- 3) Drained marker for the safe downgrade
--
--    tokenhub-v07-rollback.sql refuses to run while any order is PAID, because a
--    PAID order means "money taken, quota not delivered" and rewriting its status
--    (to MOCK_SETTLED or to UNPAID) would either fake a grant or re-open a paid
--    order for a second payment. Operators must therefore drain those orders first
--    via /admin/settlement/drain, which applies the same idempotent grant logic the
--    consumer uses. drained_at records that decision; the guard ignores orders whose
--    drained_at is set, so an audit trail survives the downgrade.
-- ---------------------------------------------------------------------------
ALTER TABLE token_grant
  ADD COLUMN drained_at TIMESTAMP NULL AFTER granted_at;
