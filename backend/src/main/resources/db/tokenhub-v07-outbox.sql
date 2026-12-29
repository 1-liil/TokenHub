-- ============================================================================
-- V0.7  RabbitMQ + Transactional Outbox
-- Apply on the designated V0.7 schema with the order consumers stopped.
-- Rollback script is at the bottom of this file.
--
-- What changes and why
-- --------------------
-- Before V0.7 a successful payment credited the quota inside the same transaction
-- as the order update (see the old TokenSettlement.pay). That is simple and at
-- first glance correct, but it welds three unrelated concerns into one 15s
-- transaction: taking the money, adding balance, writing the ledger. It also means
-- the HTTP request carries the cost of a balance update on a hot account row.
--
-- V0.7 splits it:
--   txn A (synchronous, small)  : order UNPAID -> PAID, payment row, outbox row
--   txn B (asynchronous, retried): balance += delta, ledger row, order -> MOCK_SETTLED
--
-- The only new correctness obligation this creates is "the two must not both
-- happen, and must not both be missed". token_outbox plus a UNIQUE key on the
-- aggregate event gives the first half; token_transaction.uq_grant (already there
-- from V0.6) plus the status CAS in the consumer gives the second half.
-- ============================================================================

-- ---------------------------------------------------------------------------
-- 1) Order lifecycle gains the intermediate PAID state
--    UNPAID -> PAID (money taken, grant pending) -> MOCK_SETTLED (granted)
--    UNPAID -> CLOSED (payment timeout, unchanged)
--
--    PAID is APPENDED to the end of the list on purpose. Adding a value in the
--    middle renumbers the existing members' implicit ordinals and forces
--    ALGORITHM=COPY (full table rebuild + rebuild of nothing else, but a lock).
--    Appending is ALGORITHM=INSTANT in MySQL 8.0. The visible cost is that the
--    declaration order no longer matches the lifecycle order; that is a comment
--    problem, not a data problem.
-- ---------------------------------------------------------------------------
ALTER TABLE token_order
  MODIFY status ENUM('UNPAID','MOCK_SETTLED','CLOSED','PAID') NOT NULL DEFAULT 'UNPAID',
  ADD COLUMN paid_at TIMESTAMP NULL AFTER settled_at;

-- ---------------------------------------------------------------------------
-- 2) The outbox itself
--
--    Design notes that matter more than the column list:
--
--    event_id           Business-facing identity of the event. It is the value the
--                       consumer stores for deduplication, and the value carried in
--                       the AMQP messageId. Generated once when the outbox row is
--                       written, NOT when it is published - republishing the same
--                       row must reuse the same id, otherwise the consumer's
--                       deduplication stops working exactly when it is needed.
--
--    uq_aggregate_event "one grant event per order", enforced by the database and
--                       not by application logic. A duplicate payment request that
--                       somehow reaches the insert loses on this key instead of
--                       producing a second grant request. The application still
--                       checks the order status first; this is the belt to that
--                       suspenders, because the status check and the insert are
--                       separated by nothing but trust.
--
--    state machine      PENDING -> SENDING -> SENT
--                                 \-> PENDING (retry, next_attempt_at in future)
--                                 \-> FAILED  (attempts exhausted, needs a human)
--                       SENDING is the interesting one. A row only reaches SENT if
--                       the broker confirmed AND the message was routable AND the
--                       follow-up UPDATE committed. If the process dies between the
--                       broker confirm and that UPDATE, the row is left in SENDING
--                       with a lease that expires; the recovery sweep returns it to
--                       PENDING and it is published again. Duplicate delivery is
--                       expected and absorbed by the consumer's idempotency. The
--                       opposite policy - mark SENT before publishing - would lose
--                       the message instead, which cannot be repaired.
--
--    lease_owner/until  Concurrency control for multiple dispatcher instances.
--                       Claiming is a conditional UPDATE whose WHERE clause contains
--                       the exact state the previous owner believed, so exactly one
--                       instance sees rowcount=1. A lease that expires means the
--                       owner died; it says nothing about whether the send happened.
--
--    attempts           Incremented at CLAIM time, not at failure time. A row whose
--                       sender crashes on every attempt must still count those
--                       attempts, otherwise a poison row loops forever.
-- ---------------------------------------------------------------------------
CREATE TABLE token_outbox (
  id              BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  event_id        CHAR(36)        NOT NULL,
  aggregate_type  VARCHAR(32)     NOT NULL,
  aggregate_id    BIGINT          NOT NULL,
  event_type      VARCHAR(64)     NOT NULL,
  payload         MEDIUMTEXT      NOT NULL,
  state           ENUM('PENDING','SENDING','SENT','FAILED') NOT NULL DEFAULT 'PENDING',
  attempts        INT             NOT NULL DEFAULT 0,
  next_attempt_at TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,
  last_error      VARCHAR(512)    NULL,
  lease_owner     VARCHAR(64)     NULL,
  lease_until     TIMESTAMP       NULL,
  created_at      TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at      TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  sent_at         TIMESTAMP       NULL,
  PRIMARY KEY (id),
  -- Message identity for consumer-side deduplication.
  UNIQUE KEY uq_event_id (event_id),
  -- Business identity: an order can request a grant exactly once.
  UNIQUE KEY uq_aggregate_event (aggregate_type, aggregate_id, event_type),
  -- Due scan. state is an equality predicate, so the index is usable; a
  -- "state IN ('PENDING','FAILED')" scan would produce two ranges and fall back to
  -- a filesort, which is why the recovery sweep below is a separate statement.
  KEY ix_due (state, next_attempt_at, id),
  -- Expired-lease sweep.
  KEY ix_lease (state, lease_until)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- ---------------------------------------------------------------------------
-- 3) Grant record: the consumer-side state machine, distinct from payment state
--
--    token_order.status answers "was the money taken".  token_grant.state answers
--    "was the quota delivered". Conflating them was the original design's weakness:
--    there was no way to express "paid but not yet granted", so a stuck order was
--    indistinguishable from an unpaid one in every operator query.
--
--    order_id is the primary key - one grant per order, so a replayed event finds
--    the existing row instead of inventing a second one.
-- ---------------------------------------------------------------------------
CREATE TABLE token_grant (
  order_id    BIGINT       NOT NULL,
  event_id    CHAR(36)     NOT NULL,
  user_id     BIGINT UNSIGNED NOT NULL,
  model_id    BIGINT       NOT NULL,
  token_count BIGINT       NOT NULL,
  state       ENUM('PENDING','GRANTED') NOT NULL DEFAULT 'PENDING',
  attempts    INT          NOT NULL DEFAULT 0,
  last_error  VARCHAR(512) NULL,
  created_at  TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at  TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  granted_at  TIMESTAMP    NULL,
  PRIMARY KEY (order_id),
  -- Defence in depth: even if a second outbox row were ever produced for the same
  -- event id, only one grant row could reference it.
  UNIQUE KEY uq_grant_event (event_id),
  KEY ix_state (state, created_at),
  CONSTRAINT fk_grant_order FOREIGN KEY (order_id) REFERENCES token_order(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- ---------------------------------------------------------------------------
-- 4) Dead letters, materialised for querying
--
--    RabbitMQ can hold dead-lettered messages, but operators need to filter by
--    order, read the failure reason, and replay one specific message. Doing that
--    through the management HTTP API means the query interface depends on the
--    broker being reachable, which is exactly when it is not. A listener therefore
--    drains the DLQ into this table and acks; the table is the source of truth for
--    "what failed", the queue only for "what has not been drained yet".
--
--    No unique key on event_id: a message can be replayed, fail differently, and be
--    dead-lettered again. Each occurrence is its own row and its own evidence.
-- ---------------------------------------------------------------------------
CREATE TABLE token_dead_letter (
  id            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  event_id      CHAR(36)     NOT NULL,
  order_id      BIGINT       NULL,
  payload       MEDIUMTEXT   NOT NULL,
  error_type    VARCHAR(128) NULL,
  error_message VARCHAR(512) NULL,
  attempts      INT          NOT NULL DEFAULT 0,
  state         ENUM('NEW','REPLAYED') NOT NULL DEFAULT 'NEW',
  received_at   TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
  replayed_at   TIMESTAMP    NULL,
  PRIMARY KEY (id),
  KEY ix_event (event_id),
  KEY ix_order (order_id),
  KEY ix_state (state, received_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- ---------------------------------------------------------------------------
-- 5) Reconciliation support
--
--    "Paid but not granted" is the V0.7 analogue of the V0.6 UNPAID_OVERDUE check.
--    The index lets the operator query find stuck orders without scanning the whole
--    order table; the join to token_grant is on a primary key.
-- ---------------------------------------------------------------------------
ALTER TABLE token_order ADD KEY ix_order_paid (status, paid_at, id);

-- ============================================================================
-- Rollback: see src/main/resources/db/tokenhub-v07-rollback.sql
--
-- It is NOT a DROP list. A PAID row means "money taken, quota not delivered", and there
-- is no status value in the V0.6 ENUM that can represent that fact. An earlier version of
-- this comment suggested `UPDATE token_order SET status='MOCK_SETTLED' WHERE status='PAID'`
-- which would have marked those orders as delivered without crediting anything - a silent
-- customer-facing loss. The V0.6-state alternative, `SET status='UNPAID'`, is just as bad:
-- it re-opens a paid order for a second charge.
--
-- The downgrade script therefore refuses to run while any PAID order, in-flight outbox
-- row, FAILED outbox row or PENDING grant exists, and tells the operator to drain them
-- through /admin/settlement/drain first. No row's status is ever rewritten.
-- ============================================================================
