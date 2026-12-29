-- V0.6.1 / T2 — timeout closing of unpaid orders.
-- Design: docs/T2-超时关单设计方案.md §5.1
--
-- Apply with the order consumers stopped. Re-running this file fails loudly
-- (duplicate column / index), which is intentional: a silent no-op would let a
-- half-applied schema look healthy.
--
-- Why one ALTER instead of four: MySQL 8.0 can do MODIFY ENUM + ADD COLUMN +
-- ADD INDEX in a single INPLACE operation, so the table is copied once instead
-- of four times. The order inside the statement is irrelevant to the result.

-- 1) Order lifecycle: UNPAID -> MOCK_SETTLED (pay) | CLOSED (timeout).
--    'CLOSED' is appended at the end: existing rows keep their numeric value.
ALTER TABLE token_order
  MODIFY status ENUM('UNPAID','MOCK_SETTLED','CLOSED') NOT NULL DEFAULT 'UNPAID',
  ADD COLUMN closed_at TIMESTAMP NULL,
  ADD COLUMN close_reason VARCHAR(32) NULL,
  ADD INDEX ix_order_status_created (status, create_time, id);

-- 2) Compensation task type. Default keeps every historical row classified as
--    the A-class (build-failure release), which is exactly what they are.
ALTER TABLE token_stock_task
  ADD COLUMN task_type ENUM('BUILD_FAIL_RELEASE','ORDER_CLOSE_RELEASE')
      NOT NULL DEFAULT 'BUILD_FAIL_RELEASE' AFTER order_id;

-- ============================================================================
-- Rollback (keep in the same deploy batch, do not improvise under pressure):
--
--   ALTER TABLE token_stock_task DROP COLUMN task_type;
--   ALTER TABLE token_order DROP INDEX ix_order_status_created,
--                             DROP COLUMN close_reason,
--                             DROP COLUMN closed_at;
--   -- Only if the CLOSED rows are gone; shrinking an ENUM silently converts
--   -- them to '' (or fails in strict mode). Verify first:
--   SELECT COUNT(*) FROM token_order WHERE status='CLOSED';   -- must be 0
--   ALTER TABLE token_order MODIFY status ENUM('UNPAID','MOCK_SETTLED')
--     NOT NULL DEFAULT 'UNPAID';
--
-- Note: the index is (status, create_time, id) but MySQL 8.0 still reports
-- "Using filesort" for `state IN ('READY','RETRY')`-style multi-range scans
-- (measured on token_stock_task, see wiki/11). For the close scan the predicate
-- is a single `status='UNPAID'` equality, so the index is usable as-is; this is
-- asserted by the T-C tests, not assumed.
-- ============================================================================
