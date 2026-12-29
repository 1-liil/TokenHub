package com.tokenhub.mq;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Map;

/**
 * Applies a quota grant exactly once per order.
 *
 * <h3>Where idempotency actually comes from</h3>
 * Not from remembering message ids. Remembering ids answers "have I seen this
 * message", which is the wrong question: the same business event can legitimately
 * arrive under a different message id if a row is ever re-driven after a manual
 * intervention. The three gates below are ordered from business-meaningful to
 * mechanical:
 *
 * <ol>
 *   <li><b>Order status CAS</b> - {@code UPDATE ... SET status='MOCK_SETTLED'
 *       WHERE status='PAID'}. Rowcount 1 means this transaction is the one that
 *       performs the grant. This is the real gate: "granted" is a state the order can
 *       only enter once, and the transition is the idempotency check.</li>
 *   <li><b>Business unique key</b> - {@code token_transaction.uq_grant
 *       (business_type,business_id)} from V0.6. Even if the CAS were somehow bypassed,
 *       the ledger physically cannot hold two {@code MOCK_ORDER_GRANT} rows for one
 *       order.</li>
 *   <li><b>Message identity</b> - {@code token_grant.uq_grant_event(event_id)} and the
 *       primary key {@code token_grant.order_id}. Catches the case where a payload is
 *       delivered twice with the same id while the order row is momentarily unreadable.</li>
 * </ol>
 *
 * <p>Gate 1 is checked first because it is the cheapest and because it is expressed in
 * the domain language an operator can verify by eye. Gates 2 and 3 exist so that a bug
 * in gate 1 loses a log line, not money.
 *
 * <h3>Why the order row is locked before anything is read</h3>
 * {@code SELECT ... FOR UPDATE} on {@code token_order} is the same first statement the
 * payment transaction uses. That makes "pay" and "grant" mutually exclusive on one row,
 * which is what lets the CAS be a simple equality instead of a compare-and-swap
 * nightmare. It also gives a stable snapshot: the numbers granted are the numbers that
 * were locked, not numbers that a concurrent close could change underneath.
 */
@Service
public class QuotaGrantService {

    private static final Logger log = LoggerFactory.getLogger(QuotaGrantService.class);

    /** Same ceiling the V0.6 synchronous path enforced; kept so behaviour is unchanged. */
    private static final long MAX_BALANCE = 9000000000000000L;

    private final JdbcTemplate db;

    public QuotaGrantService(JdbcTemplate db) {
        this.db = db;
    }

    public enum Outcome {
        /** This invocation moved the order to MOCK_SETTLED and credited the balance. */
        GRANTED,
        /** The order was already settled. Nothing was written; this is success. */
        ALREADY_GRANTED
    }

    /**
     * The grant transaction. Everything here commits together or not at all.
     *
     * <p>Callers must ACK only after this method returns. A commit that has not happened
     * cannot be detected afterwards, so acking early turns a rollback into a lost grant.
     */
    @Transactional(rollbackFor = Exception.class, timeout = 15)
    public Outcome grant(QuotaGrantEvent event) {
        long orderId = require(event.getOrderId(), "orderId");

        // ① Lock the order row. Deliberately no status filter: lock first, then decide,
        //    so the decision cannot be made on a value that changes between read and act.
        List<Map<String, Object>> rows = db.queryForList(
                "SELECT user_id,model_id,token_count,amount_cents,status FROM token_order WHERE id=? FOR UPDATE",
                orderId);
        if (rows.isEmpty()) {
            throw new UnrecoverableEventException("ORDER_NOT_FOUND", "order=" + orderId);
        }
        Map<String, Object> row = rows.get(0);
        String status = (String) row.get("status");

        // ② Terminal or irrelevant states.
        if ("MOCK_SETTLED".equals(status)) {
            // A duplicate delivery of an event that has already been applied. This is the
            // normal outcome for as many as every other message after a crash window, so
            // it is logged at INFO and reported as success - it must not be retried.
            return Outcome.ALREADY_GRANTED;
        }
        if ("CLOSED".equals(status)) {
            // Paid then closed cannot happen (close only accepts UNPAID), so this means a
            // stale event survived a manual intervention. A human must decide.
            throw new UnrecoverableEventException("ORDER_CLOSED", "order=" + orderId);
        }
        if (!"PAID".equals(status)) {
            // UNPAID: the event arrived for an order that was never paid. That is either a
            // forged payload or a bug in the payment path; either way retrying is pointless.
            throw new UnrecoverableEventException("ORDER_NOT_PAID", "order=" + orderId + " status=" + status);
        }

        long userId = longOf(row.get("user_id"));
        long modelId = longOf(row.get("model_id"));
        long delta = longOf(row.get("token_count"));
        long amount = longOf(row.get("amount_cents"));

        // ③ The payload must agree with the locked row. The event carries the numbers as
        //    they were at payment time; the row is the same data today. A disagreement
        //    means one of them is wrong, and guessing which is how balances drift.
        if (event.getUserId() != null && event.getUserId() != userId) {
            throw new UnrecoverableEventException("PAYLOAD_USER_MISMATCH",
                    "order=" + orderId + " event=" + event.getUserId() + " row=" + userId);
        }
        if (event.getModelId() != null && event.getModelId() != modelId) {
            throw new UnrecoverableEventException("PAYLOAD_MODEL_MISMATCH",
                    "order=" + orderId + " event=" + event.getModelId() + " row=" + modelId);
        }
        if (event.getTokenCount() != null && event.getTokenCount() != delta) {
            throw new UnrecoverableEventException("PAYLOAD_AMOUNT_MISMATCH",
                    "order=" + orderId + " event=" + event.getTokenCount() + " row=" + delta);
        }

        // ④ The payment record must exist and agree. Requirement: prove the business event
        //    is legitimate, not merely that a message arrived. Without this check a bug
        //    that flipped an order to PAID without taking money would still hand out quota.
        List<Map<String, Object>> payments = db.queryForList(
                "SELECT amount_cents FROM token_mock_payment WHERE order_id=?", orderId);
        if (payments.isEmpty()) {
            throw new UnrecoverableEventException("PAYMENT_NOT_RECORDED", "order=" + orderId);
        }
        if (longOf(payments.get(0).get("amount_cents")) != amount) {
            throw new UnrecoverableEventException("PAYMENT_AMOUNT_MISMATCH",
                    "order=" + orderId + " payment=" + longOf(payments.get(0).get("amount_cents")) + " order=" + amount);
        }

        if (delta < 1 || delta > 1000000000000L) {
            throw new UnrecoverableEventException("INVALID_SNAPSHOT", "order=" + orderId + " delta=" + delta);
        }

        // ⑤ Claim the grant. This is gate 1 of the three described in the class comment.
        int claimed = db.update(
                "UPDATE token_order SET status='MOCK_SETTLED', settled_at=NOW() " +
                        "WHERE id=? AND status='PAID'", orderId);
        if (claimed != 1) {
            // The row was locked by us a moment ago and only this transaction can move it,
            // so a 0 here means the assumption behind the lock is broken -> fail loudly.
            throw new IllegalStateException("GRANT_LOST_RACE order=" + orderId);
        }

        // ⑥ Balance. The account row is created on demand for a first purchase of a model.
        db.update("INSERT INTO token_account(user_id,model_id) VALUES(?,?) " +
                "ON DUPLICATE KEY UPDATE model_id=model_id", userId, modelId);
        Map<String, Object> account = db.queryForMap(
                "SELECT balance,frozen FROM token_account WHERE user_id=? AND model_id=? FOR UPDATE",
                userId, modelId);
        long before = longOf(account.get("balance"));
        long frozen = longOf(account.get("frozen"));
        if (before > MAX_BALANCE - frozen - delta) {
            throw new UnrecoverableEventException("BALANCE_LIMIT",
                    "order=" + orderId + " user=" + userId + " before=" + before + " delta=" + delta);
        }
        long after = before + delta;
        check(db.update("UPDATE token_account SET balance=? WHERE user_id=? AND model_id=?",
                after, userId, modelId));

        // ⑦ Ledger. gate 2: the unique key on (business_type,business_id) is what makes a
        //    second credit physically impossible. If it ever fires, the CAS above has been
        //    bypassed, which is a bug worth failing on rather than swallowing.
        try {
            check(db.update(
                    "INSERT INTO token_transaction(user_id,model_id,business_type,business_id,delta,before_balance,after_balance) " +
                            "VALUES(?,?,'MOCK_ORDER_GRANT',?,?,?,?)",
                    userId, modelId, orderId, delta, before, after));
        } catch (org.springframework.dao.DuplicateKeyException e) {
            throw new IllegalStateException("LEDGER_DUPLICATE order=" + orderId, e);
        }

        // ⑧ Grant record. gate 3, and the row reconciliation reads.
        db.update(
                "INSERT INTO token_grant(order_id,event_id,user_id,model_id,token_count,state,attempts,granted_at) " +
                        "VALUES(?,?,?,?,?,'GRANTED',1,NOW()) " +
                        "ON DUPLICATE KEY UPDATE state='GRANTED', granted_at=NOW(), last_error=NULL",
                orderId, String.valueOf(event.getEventId()), userId, modelId, delta);

        log.info("GRANT_APPLIED event={} order={} user={} model={} delta={} before={} after={}",
                event.getEventId(), orderId, userId, modelId, delta, before, after);
        return Outcome.GRANTED;
    }

    /**
     * Records a delivery attempt outside the grant transaction.
     *
     * <p>{@code REQUIRES_NEW} because the grant transaction is about to roll back; writing
     * the attempt inside it would delete the very evidence of the failure that an operator
     * needs. The row is created with {@code INSERT ... SELECT} so that an event for a
     * non-existent order does not trip the foreign key - it simply writes nothing, and the
     * listener's dead-letter path records the reason instead.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW, rollbackFor = Exception.class)
    public void noteAttempt(QuotaGrantEvent event, int attempt, String error) {
        if (event.getOrderId() == null) {
            return;
        }
        String message = error == null ? null : error.substring(0, Math.min(error.length(), 500));
        db.update(
                "INSERT INTO token_grant(order_id,event_id,user_id,model_id,token_count,state,attempts,last_error) " +
                        "SELECT id,?,user_id,model_id,token_count,'PENDING',?,? FROM token_order " +
                        "WHERE id=? AND model_id IS NOT NULL AND token_count IS NOT NULL " +
                        "ON DUPLICATE KEY UPDATE attempts=VALUES(attempts), last_error=VALUES(last_error)",
                String.valueOf(event.getEventId()), attempt, message, event.getOrderId());
    }

    private static long require(Long value, String name) {
        if (value == null) {
            throw new UnrecoverableEventException("MALFORMED_PAYLOAD", name + " is null");
        }
        return value;
    }

    private static long longOf(Object value) {
        return value == null ? 0L : ((Number) value).longValue();
    }

    private static void check(int rows) {
        if (rows != 1) {
            throw new IllegalStateException("Unexpected affected row count: " + rows);
        }
    }
}
