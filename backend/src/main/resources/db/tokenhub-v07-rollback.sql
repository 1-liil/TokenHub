-- ============================================================================
-- V0.7 -> V0.6 downgrade. THIS SCRIPT DELETES DATA. Read the guards first.
--
-- Why there is no "UPDATE token_order SET status=... WHERE status='PAID'" line here
-- ---------------------------------------------------------------------------
-- Two versions of this script existed while V0.7 was being built, and both were wrong
-- in the same way: they rewrote the status of an order whose money had been taken but
-- whose quota had not been delivered.
--
--   SET status='MOCK_SETTLED'  -> the order now claims to be settled with no ledger
--                                 row and no balance change. Every reconciliation
--                                 query agrees it is fine, and the customer has paid
--                                 for tokens that do not exist. This is worse than a
--                                 visible failure because nothing points at it.
--   SET status='UNPAID'        -> the order becomes payable again. The customer is
--                                 charged twice, or the second payment fails on the
--                                 token_mock_payment primary key and the "unpaid"
--                                 order is stuck forever.
--
-- A status column cannot express "paid, quota owed". That is the whole reason V0.7
-- introduced PAID as a separate state; collapsing it back is a data decision, not a
-- schema decision, and it has to be made by a human for each order.
--
-- So the downgrade REFUSES to run while the facts it would have to erase still exist.
-- The operator resolves them first, with the application's own code:
--
--   # 1. stop taking payments and stop the dispatcher (no new PAID rows appear)
--   export TOKENHUB_OUTBOX_ENABLED=false
--
--   # 2. credit whatever is still owed, using the same idempotent grant the consumer
--   #    uses - NOT a hand-written UPDATE
--   curl -X POST -H 'authorization: <admin>' \
--        'http://127.0.0.1:8081/admin/settlement/drain?limit=500&ageSeconds=5'
--   # repeat until remainingPaid == 0
--
--   # 3. confirm nothing is in flight or unexplained
--   curl -H 'authorization: <admin>' http://127.0.0.1:8081/admin/settlement/consistency
--   curl -H 'authorization: <admin>' http://127.0.0.1:8081/admin/outbox/summary
--
--   # 4. only then run this script
--
-- FAILED outbox rows also block the downgrade. Each one is an event whose fate is
-- unknown: it may or may not have been delivered. They must be redriven, or explicitly
-- resolved (the grant either exists and the row is noise, or it does not and the drain
-- will create it), before the table holding that evidence is dropped.
-- ============================================================================

DROP PROCEDURE IF EXISTS tokenhub_v07_downgrade;

DELIMITER $$

CREATE PROCEDURE tokenhub_v07_downgrade()
BEGIN
    DECLARE paid_orders     INT DEFAULT 0;
    DECLARE inflight_events INT DEFAULT 0;
    DECLARE failed_events   INT DEFAULT 0;
    DECLARE pending_grants  INT DEFAULT 0;
    DECLARE msg VARCHAR(255);

    SELECT COUNT(*) INTO paid_orders    FROM token_order  WHERE status = 'PAID';
    SELECT COUNT(*) INTO inflight_events FROM token_outbox WHERE state IN ('PENDING','SENDING');
    SELECT COUNT(*) INTO failed_events  FROM token_outbox WHERE state = 'FAILED';
    SELECT COUNT(*) INTO pending_grants FROM token_grant  WHERE state = 'PENDING';

    -- MESSAGE_TEXT is limited to 128 characters, and exceeding it does NOT truncate: it
    -- replaces the message with "Data too long for condition item 'MESSAGE_TEXT'". A
    -- first version of this script used sentences of ~150 chars, so every guard reported
    -- that useless error instead of its reason. Messages are kept short and then clipped
    -- anyway, because a guard that says nothing is worse than no guard: the operator
    -- learns to re-run the script until it works.
    IF paid_orders > 0 THEN
        SET msg = LEFT(CONCAT('REFUSING: ', paid_orders,
            ' order(s) PAID but not granted; drain them first (/admin/settlement/drain)'), 128);
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = msg;
    END IF;

    IF inflight_events > 0 THEN
        SET msg = LEFT(CONCAT('REFUSING: ', inflight_events,
            ' outbox event(s) PENDING/SENDING; stop dispatcher, let them settle or drain'), 128);
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = msg;
    END IF;

    IF failed_events > 0 THEN
        SET msg = LEFT(CONCAT('REFUSING: ', failed_events,
            ' outbox event(s) FAILED with unknown outcome; redrive or resolve each one'), 128);
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = msg;
    END IF;

    IF pending_grants > 0 THEN
        SET msg = LEFT(CONCAT('REFUSING: ', pending_grants,
            ' grant record(s) PENDING (consumer attempt never completed)'), 128);
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = msg;
    END IF;

    -- Guards passed: every order is either settled (and therefore has its ledger row) or
    -- never paid. Only now is it true that no information is destroyed by removing the
    -- V0.7 tables.

    DROP TABLE IF EXISTS token_dead_letter;
    DROP TABLE IF EXISTS token_grant;
    DROP TABLE IF EXISTS token_outbox;

    -- No row is rewritten here. The ENUM can only be narrowed because the guard above
    -- proved that no row holds the value being removed.
    ALTER TABLE token_order
        DROP KEY ix_order_paid,
        DROP COLUMN paid_at,
        MODIFY status ENUM('UNPAID','MOCK_SETTLED','CLOSED') NOT NULL DEFAULT 'UNPAID';
END$$

DELIMITER ;

CALL tokenhub_v07_downgrade();
DROP PROCEDURE IF EXISTS tokenhub_v07_downgrade;

-- Verification (run manually afterwards):
--   SHOW COLUMNS FROM token_order LIKE 'status';   -- must not contain PAID
--   SHOW TABLES LIKE 'token_%';                    -- no outbox/grant/dead_letter
-- The application must then be started with the V0.6 artifact; the V0.7 jar writes to
-- tables that no longer exist and will fail its first payment.
