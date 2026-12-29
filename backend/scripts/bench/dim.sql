-- ---------------------------------------------------------------------------
-- Benchmark fixture, part 1: dimensions and the derived history spine.
--
-- Required session variables (set by scripts/bench-seed.sh):
--   @users        number of synthetic users            (default 100000)
--   @hist_acts    "history" activities, one order each per user
--   @supply_acts  activities that the load test may create unpaid orders on
--   @orders       @users * @hist_acts
--   @tok          token_count of the demo text package (must match token_package.id=1)
--   @price        price_cents of the same package
--
-- Shape, and why it looks like this
-- ---------------------------------
-- token_order carries UNIQUE KEY uq_user_activity(user_id,activity_id). That single
-- constraint decides the whole fixture: "one million orders" cannot mean "one million
-- orders for one user", it means users x activities. 100000 users x 10 activities is
-- therefore not an arbitrary choice, it is the only shape that reaches 1e6 orders
-- without inventing a second user table.
--
-- Order ids 1..1e6 are the marker that separates pre-generated history from real
-- traffic: the application's RedisIdWorker emits (epochSeconds-1640995200)<<32|counter,
-- i.e. ~6.6e17 today. Nothing seeded here can be mistaken for a measured transaction,
-- and no measured transaction can land in the seeded range.
-- ---------------------------------------------------------------------------

INSERT INTO tb_user(id, phone, nick_name)
SELECT n, CONCAT('188', LPAD(n, 8, '0')), CONCAT('bench-', LPAD(n, 6, '0'))
FROM bench_seq WHERE n <= @users;

-- History activities are CLOSED with stock exhausted (exactly one order per user was
-- recorded against each), which is the only internally consistent story for a sold-out
-- past event. Supply activities stay PUBLISHED: the load generator inserts UNPAID orders
-- on them directly, so their stock is never consumed by the seckill path.
INSERT INTO seckill_activity(id, package_id, title, price_cents, initial_stock, stock,
                             begin_epoch, end_epoch, version, status,
                             snapshot_package_name, snapshot_token_count, snapshot_model_key,
                             snapshot_provider_code, snapshot_model_id)
SELECT 1000 + n,
       1,
       IF(n <= @hist_acts, CONCAT('历史活动 #', 1000 + n), CONCAT('压测供给活动 #', 1000 + n)),
       @price,
       IF(n <= @hist_acts, @users, 500000),
       IF(n <= @hist_acts, 0, 500000),
       @hist_begin, @hist_end, 1,
       IF(n <= @hist_acts, 'CLOSED', 'PUBLISHED'),
       @pkg_name, @tok, 'demo-text-v1', 'demo-labs', 1
FROM bench_seq WHERE n <= @hist_acts + @supply_acts;

-- One account per user, holding exactly what the history granted.
-- @hist_acts * @tok is not a guess: the ledger rows below are generated as a chain
-- 0 -> @tok -> 2*@tok -> ... -> @hist_acts*@tok, so the closing balance is the sum.
INSERT INTO token_account(user_id, model_id, balance, frozen)
SELECT n, 1, @hist_acts * @tok, 0
FROM bench_seq WHERE n <= @users;

-- ---------------------------------------------------------------------------
-- bench_hist: the derived spine every fact table is projected from.
--
-- Materialised rather than repeated inline so that each fact INSERT stays readable and,
-- more importantly, so that all five fact tables are guaranteed to agree on the same
-- (user, activity, created_at, amount, token_count) for a given order id. Deriving the
-- timestamp five times independently would leave the ledger and the order free to drift
-- apart by a second, which no assertion would catch but which would make the
-- "settled_at >= paid_at >= create_time" invariant false.
--
-- The timestamp spread is deliberate: activity cohorts are 20 days apart, users are
-- staggered within a day, so `created_at` is spread over ~7 months. A fixture where all
-- one million rows share one timestamp would make every index scan look equally good
-- because the index would be trivially ordered.
--
-- This table is fixture scaffolding, not application data. It is not referenced by any
-- application query, and the report says so.
-- ---------------------------------------------------------------------------
DROP TABLE IF EXISTS bench_hist;
CREATE TABLE bench_hist (
  n            INT UNSIGNED    NOT NULL PRIMARY KEY,
  user_id      BIGINT UNSIGNED NOT NULL,
  activity_id  BIGINT          NOT NULL,
  token_count  BIGINT          NOT NULL,
  amount_cents BIGINT          NOT NULL,
  created      TIMESTAMP       NOT NULL
) ENGINE=InnoDB;

INSERT INTO bench_hist(n, user_id, activity_id, token_count, amount_cents, created)
SELECT n,
       ((n - 1) MOD @users) + 1,
       1001 + ((n - 1) DIV @users),
       @tok,
       @price,
       TIMESTAMPADD(SECOND,
                    ((n - 1) DIV @users) * 1728000
                    + (((n - 1) MOD @users) MOD 20) * 86400
                    + ((((n - 1) MOD @users) * 37) MOD 86400),
                    @base)
FROM bench_seq WHERE n <= @orders;
