-- ---------------------------------------------------------------------------
-- Fixture consistency checks. Every line is one claim, printed as
--   OK <name> <value>        the claim holds
--   MISMATCH <name> <value>  it does not, and the runner exits non-zero
--
-- The point of printing OK lines as well is that a report can quote the actual counts
-- instead of an assertion that they were checked. "0 duplicates" says nothing about
-- whether the query ran; "OK duplicate_ledger_rows 0" plus the same line for a
-- deliberately corrupted row (which the runner does once, see --self-test) does.
-- ---------------------------------------------------------------------------

SELECT CONCAT(IF(COUNT(*) = @orders, 'OK', 'MISMATCH'), ' orders ', COUNT(*))
FROM token_order;

SELECT CONCAT(IF(COUNT(*) = @orders, 'OK', 'MISMATCH'), ' orders_settled ', COUNT(*))
FROM token_order WHERE status = 'MOCK_SETTLED' AND settled_at IS NOT NULL AND paid_at IS NOT NULL;

SELECT CONCAT(IF(COUNT(*) = @orders, 'OK', 'MISMATCH'), ' ledger_rows ', COUNT(*))
FROM token_transaction;

SELECT CONCAT(IF(COUNT(*) = @orders, 'OK', 'MISMATCH'), ' grants_granted ', COUNT(*))
FROM token_grant WHERE state = 'GRANTED';

SELECT CONCAT(IF(COUNT(*) = @orders, 'OK', 'MISMATCH'), ' outbox_sent ', COUNT(*))
FROM token_outbox WHERE state = 'SENT' AND sent_at IS NOT NULL;

-- Anything not SENT here would be picked up by the dispatcher on its next tick and
-- published during the benchmark, i.e. the fixture would generate traffic of its own.
SELECT CONCAT(IF(COUNT(*) = 0, 'OK', 'MISMATCH'), ' outbox_not_sent ', COUNT(*))
FROM token_outbox WHERE state <> 'SENT';

SELECT CONCAT(IF(COUNT(*) = @orders, 'OK', 'MISMATCH'), ' payments ', COUNT(*))
FROM token_mock_payment;

SELECT CONCAT(IF(COUNT(*) = @users, 'OK', 'MISMATCH'), ' accounts ', COUNT(*))
FROM token_account;

-- Referential closure, checked explicitly even though the FKs exist: a fixture loaded
-- with foreign_key_checks=0 would pass the FK constraints by never evaluating them.
SELECT CONCAT(IF(COUNT(*) = 0, 'OK', 'MISMATCH'), ' orders_without_grant ', COUNT(*))
FROM token_order o LEFT JOIN token_grant g ON g.order_id = o.id WHERE g.order_id IS NULL;

SELECT CONCAT(IF(COUNT(*) = 0, 'OK', 'MISMATCH'), ' orders_without_ledger ', COUNT(*))
FROM token_order o LEFT JOIN token_transaction t
       ON t.business_type = 'MOCK_ORDER_GRANT' AND t.business_id = o.id
WHERE t.business_id IS NULL;

SELECT CONCAT(IF(COUNT(*) = 0, 'OK', 'MISMATCH'), ' orders_without_outbox ', COUNT(*))
FROM token_order o LEFT JOIN token_outbox x
       ON x.aggregate_type = 'TOKEN_ORDER' AND x.aggregate_id = o.id
WHERE x.aggregate_id IS NULL;

SELECT CONCAT(IF(COUNT(*) = 0, 'OK', 'MISMATCH'), ' orders_without_payment ', COUNT(*))
FROM token_order o LEFT JOIN token_mock_payment p ON p.order_id = o.id WHERE p.order_id IS NULL;

-- Duplicate delivery is the failure mode the consumer's idempotency exists to prevent;
-- a fixture that already contains one would mask it.
SELECT CONCAT(IF(COUNT(*) = 0, 'OK', 'MISMATCH'), ' duplicate_ledger_rows ', COUNT(*))
FROM (SELECT business_id FROM token_transaction
      GROUP BY business_type, business_id HAVING COUNT(*) > 1) d;

-- Balance must equal the sum of the ledger, per account. This is the assertion the
-- report re-runs after every benchmark to detect double granting.
SELECT CONCAT(IF(COUNT(*) = 0, 'OK', 'MISMATCH'), ' balance_vs_ledger_gap ', COUNT(*))
FROM token_account a
JOIN (SELECT user_id, model_id, SUM(delta) AS granted
      FROM token_transaction GROUP BY user_id, model_id) t
  ON t.user_id = a.user_id AND t.model_id = a.model_id
WHERE a.balance <> t.granted;

-- The ledger is a chain: each row's before_balance must equal the previous row's
-- after_balance for the same account. Ordered by id, which is why the fixture is
-- inserted in n order.
SELECT CONCAT(IF(COUNT(*) = 0, 'OK', 'MISMATCH'), ' ledger_chain_breaks ', COUNT(*))
FROM (SELECT before_balance,
             LAG(after_balance) OVER (PARTITION BY user_id, model_id ORDER BY id) AS prev_after
      FROM token_transaction) w
WHERE prev_after IS NOT NULL AND before_balance <> prev_after;

SELECT CONCAT(IF(COUNT(*) = 0, 'OK', 'MISMATCH'), ' ledger_delta_breaks ', COUNT(*))
FROM token_transaction WHERE after_balance - before_balance <> delta;

SELECT CONCAT(IF(COUNT(*) = 0, 'OK', 'MISMATCH'), ' timestamp_disorder ', COUNT(*))
FROM token_order WHERE paid_at < create_time OR settled_at < paid_at;

-- The outbox payload must describe the same order as its aggregate_id, otherwise a
-- consumer replaying it would grant the wrong order. LIKE rather than JSON_EXTRACT
-- because this runs over a million MEDIUMTEXT rows.
SELECT CONCAT(IF(COUNT(*) = 0, 'OK', 'MISMATCH'), ' outbox_payload_mismatch ', COUNT(*))
FROM token_outbox
WHERE payload NOT LIKE CONCAT('%"orderId":', aggregate_id, ',%')
   OR payload NOT LIKE '%"userId":%';

-- ... and the userId it carries must be the order's owner, otherwise a replay grants to
-- the wrong account. Resolved by joining back to the order, one PK lookup per row.
SELECT CONCAT(IF(COUNT(*) = 0, 'OK', 'MISMATCH'), ' outbox_user_mismatch ', COUNT(*))
FROM token_outbox x JOIN token_order o ON o.id = x.aggregate_id
WHERE x.payload NOT LIKE CONCAT('%"userId":', o.user_id, ',%');

-- History activities were sold out by exactly @users orders; supply activities must
-- still hold stock, because real seckill traffic is issued against them.
SELECT CONCAT(IF(COUNT(*) = @hist_acts, 'OK', 'MISMATCH'), ' history_activities_sold_out ', COUNT(*))
FROM seckill_activity WHERE status = 'CLOSED' AND stock = 0;

SELECT CONCAT(IF(COUNT(*) = @supply_acts, 'OK', 'MISMATCH'), ' supply_activities_open ', COUNT(*))
FROM seckill_activity WHERE status = 'PUBLISHED' AND stock > 0;
