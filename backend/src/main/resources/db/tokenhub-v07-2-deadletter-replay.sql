-- ============================================================================
-- V0.7.2  Operator replay becomes an exclusive claim
-- Apply after tokenhub-v07-1-outbox-hardening.sql. Additive only: no row is
-- dropped and no existing value is rewritten (the ENUM gains a member at the end,
-- which is a metadata-only change for existing rows).
--
-- WHY THIS EXISTS
--
-- V0.7.1 closed B7 by making the *final* write conditional:
--
--     publish -> confirm -> UPDATE token_dead_letter SET state='REPLAYED'
--                           WHERE id=? AND state='NEW'      -- loser gets 409
--
-- That fixed the audit trail but not the side effect. Both operators still pass
-- the read, both still publish, and only afterwards does one of them lose the
-- CAS. So the broker sees two messages for one click. Business state stays
-- correct - the consumer's order-status CAS absorbs the duplicate - but
-- "operator replay" is an operation, and an operation that runs twice when it was
-- requested once is not idempotent no matter what the end state looks like.
--
-- The two kinds of idempotence have to be separated, because they are defended in
-- different places and fail in different directions:
--
--   business idempotence   same event delivered N times -> one grant.
--                          Defended by token_order CAS + uq_grant, at the
--                          consumer. Unchanged by this migration.
--
--   operator idempotence   one click -> one publish.
--                          Cannot be defended at the consumer (it cannot tell a
--                          replay from a redelivery), so it must be defended
--                          before the publish, with a durable claim.
--
-- Hence the state machine below. The claim is written and committed BEFORE the
-- publish, so the second click loses on the claim and never publishes at all:
--
--     NEW --claim--> REPLAYING --publish ok---> REPLAYED
--                        |
--                        +--publish failed--> NEW          (last_replay_error set)
--                        +--process died----> REPLAYING     (stale, see below)
--
-- The price of claiming first is the row that a crash leaves in REPLAYING: the
-- publish may or may not have happened, and nothing local can tell which. That
-- state is deliberately NOT auto-recovered. Recovering it automatically would
-- re-publish a message that might already be out, which is exactly the duplicate
-- this migration exists to remove. Instead the row is visible (state, owner,
-- claim time) and is cleared by an operator who has checked token_grant for that
-- order - see the reclaim endpoint. An ambiguous state that a human must resolve
-- is honest; a state nobody can explain is not.
--
-- In the normal case (no crash) there is no ambiguity at all, and the extra
-- round trip costs one indexed UPDATE per operator click - a path that runs a
-- handful of times in the life of a deployment, never in the request hot path.
-- ============================================================================

-- ---------------------------------------------------------------------------
-- 1) REPLAYING state + claim bookkeeping
--
--    The ENUM is restated in full because MySQL has no "add value" syntax for
--    an inline ENUM. 'REPLAYING' is appended last, so the numeric prefixes of
--    the existing values (NEW=1, REPLAYED=2) do not move and no stored row is
--    reinterpreted.
--
--    replay_owner is text rather than an FK: it records *who* clicked (an admin
--    id or host#pid when the caller is a script), and the operator console is the
--    only place it is read. It is not a constraint, it is an alibi.
-- ---------------------------------------------------------------------------
ALTER TABLE token_dead_letter
  MODIFY COLUMN state ENUM('NEW','REPLAYED','REPLAYING') NOT NULL DEFAULT 'NEW',
  ADD COLUMN replay_owner      VARCHAR(128) NULL
      COMMENT 'who claimed the current REPLAYING attempt' AFTER replayed_at,
  ADD COLUMN replay_claimed_at TIMESTAMP    NULL
      COMMENT 'when the claim was written; a stale claim is an unresolved replay' AFTER replay_owner,
  ADD COLUMN last_replay_error VARCHAR(512) NULL
      COMMENT 'why the last attempt returned to NEW' AFTER replay_claimed_at;

-- Finding a stale claim is a scan over unsettled rows only, so the index is on
-- state + claim time rather than on the whole table.
ALTER TABLE token_dead_letter
  ADD KEY ix_replay_claim (state, replay_claimed_at);

-- ---------------------------------------------------------------------------
-- 2) dedupe_key must keep treating a claimed row as OPEN
--
--    tokenhub-v07-1-outbox-hardening.sql generates dedupe_key as
--    IF(state='NEW', event_id, NULL). With a third state that expression would
--    silently drop the uniqueness slot the moment an operator claims a row: a
--    redelivery of the same event could then insert a second OPEN row while the
--    first is mid-replay, which is the exact duplicate evidence B5 was about.
--
--    So the expression becomes "not yet resolved" instead of "literally NEW".
--    REPLAYED is the only terminal state, and it is the only one that frees the
--    slot - which also preserves the behaviour hardening.sql wanted: after a
--    replay, a fresh failure of the same event is new evidence, not a swallowed
--    insert.
-- ---------------------------------------------------------------------------
ALTER TABLE token_dead_letter
  DROP INDEX uq_open_event,
  DROP COLUMN dedupe_key,
  ADD COLUMN dedupe_key VARCHAR(36)
      GENERATED ALWAYS AS (IF(state <> 'REPLAYED', event_id, NULL)) STORED,
  ADD UNIQUE KEY uq_open_event (dedupe_key);
