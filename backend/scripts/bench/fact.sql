-- ---------------------------------------------------------------------------
-- Benchmark fixture, part 2: fact rows for the order-id range [@lo, @hi].
--
-- Everything is projected from bench_hist, so all six tables agree by construction on
-- user, activity, amount, token_count and timestamp for a given order id. The runner
-- calls this file once per chunk and each chunk is one transaction per statement.
--
-- The fixture is a fully settled history, not a queue of pending work:
--   token_order.status      MOCK_SETTLED   (money taken, quota delivered)
--   token_grant.state       GRANTED
--   token_outbox.state      SENT           with sent_at set
--
-- The outbox state is the important one. If one million history rows were left PENDING
-- the dispatcher would try to publish them on the next tick and the benchmark would
-- measure the fixture instead of the product. Only rows created by real payments during
-- a run are ever PENDING.
-- ---------------------------------------------------------------------------

INSERT INTO token_order(id, user_id, activity_id, package_id, package_name, amount_cents,
                        token_count, model_key, provider_code, activity_title,
                        activity_version, status, create_time, model_id, paid_at, settled_at)
SELECT n, user_id, activity_id, 1, @pkg_name, amount_cents, token_count,
       'demo-text-v1', 'demo-labs', CONCAT('历史活动 #', activity_id), 1, 'MOCK_SETTLED',
       created, 1, TIMESTAMPADD(SECOND, 30, created), TIMESTAMPADD(SECOND, 31, created)
FROM bench_hist WHERE n BETWEEN @lo AND @hi;

INSERT INTO token_mock_payment(order_id, amount_cents, created_at)
SELECT n, amount_cents, TIMESTAMPADD(SECOND, 30, created)
FROM bench_hist WHERE n BETWEEN @lo AND @hi;

INSERT INTO token_grant(order_id, event_id, user_id, model_id, token_count, state,
                        attempts, created_at, granted_at)
SELECT n, CONCAT(LPAD(HEX(n), 8, '0'), '-0000-4000-8000-000000000000'),
       user_id, 1, token_count, 'GRANTED', 1,
       TIMESTAMPADD(SECOND, 30, created), TIMESTAMPADD(SECOND, 31, created)
FROM bench_hist WHERE n BETWEEN @lo AND @hi;

-- The payload reproduces QuotaGrantEvent field for field, including occurredAt. A
-- shorter placeholder would have made the 1e6-row outbox ~40% smaller than production
-- and every scan of it correspondingly cheaper than the real thing.
INSERT INTO token_outbox(event_id, aggregate_type, aggregate_id, event_type, payload,
                         state, attempts, next_attempt_at, created_at, sent_at)
SELECT CONCAT(LPAD(HEX(n), 8, '0'), '-0000-4000-8000-000000000000'),
       'TOKEN_ORDER', n, 'QUOTA_GRANT_REQUESTED',
       CONCAT('{"eventId":"', LPAD(HEX(n), 8, '0'), '-0000-4000-8000-000000000000',
              '","orderId":', n,
              ',"userId":', user_id,
              ',"modelId":1,"tokenCount":', token_count,
              ',"amountCents":', amount_cents,
              ',"occurredAt":', CAST(UNIX_TIMESTAMP(TIMESTAMPADD(SECOND, 30, created)) * 1000 AS CHAR), '}'),
       'SENT', 1, TIMESTAMPADD(SECOND, 30, created),
       TIMESTAMPADD(SECOND, 30, created), TIMESTAMPADD(SECOND, 31, created)
FROM bench_hist WHERE n BETWEEN @lo AND @hi;

-- ORDER BY n is load-bearing. token_transaction.id is AUTO_INCREMENT and the account
-- history index is (user_id, model_id, id): if ids were assigned out of order, "last 20
-- transactions" would return a chain whose before/after balances do not line up. Since
-- n ascends with the activity cohort and each user's cohorts are in time order, ordering
-- by n makes id order equal time order.
INSERT INTO token_transaction(user_id, model_id, business_type, business_id, delta,
                              before_balance, after_balance, created_at)
SELECT user_id, 1, 'MOCK_ORDER_GRANT', n, token_count,
       (activity_id - 1001) * token_count,
       (activity_id - 1001 + 1) * token_count,
       TIMESTAMPADD(SECOND, 31, created)
FROM bench_hist WHERE n BETWEEN @lo AND @hi
ORDER BY n;

INSERT INTO token_order_decision(order_id, user_id, activity_id, activity_version,
                                 decision, reason)
SELECT n, user_id, activity_id, 1, 'CREATED', NULL
FROM bench_hist WHERE n BETWEEN @lo AND @hi;
