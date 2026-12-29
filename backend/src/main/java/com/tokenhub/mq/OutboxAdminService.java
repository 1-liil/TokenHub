package com.tokenhub.mq;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Read-only queries behind the operator console.
 *
 * <h3>What "consistent" means for V0.7</h3>
 * The payment split introduced one new way to be wrong - money taken, quota not delivered -
 * so the reconciliation has to answer four separate questions, not one:
 *
 * <ol>
 *   <li><b>Paid but not granted</b>: orders in {@code PAID} with no {@code GRANTED} grant
 *       row. Non-zero is normal for a few hundred milliseconds; it is a problem when the
 *       age of the oldest one exceeds the delivery budget.</li>
 *   <li><b>Granted but not paid</b>: a {@code MOCK_ORDER_GRANT} ledger row whose order is
 *       not {@code MOCK_SETTLED}. Should be empty always; a non-empty result means the
 *       order status was moved backwards by something outside this module.</li>
 *   <li><b>Ledger vs balance</b>: for every account, the stored {@code balance} must equal
 *       the sum of ledger deltas. A mismatch means a credit was applied without a ledger
 *       row or vice versa - the classic double-credit symptom.</li>
 *   <li><b>Payment vs order</b>: every paid order has exactly one payment row, and no
 *       payment row exists for an order that was never paid.</li>
 * </ol>
 *
 * <p>Each query returns offending ids rather than a bare count, because a count tells an
 * operator that something is wrong while a list tells them what to fix. The id lists are
 * capped so a systemic failure cannot produce an unbounded JSON body.
 */
@Service
public class OutboxAdminService {

    private static final int ID_LIMIT = 50;

    private final JdbcTemplate db;

    public OutboxAdminService(JdbcTemplate db) {
        this.db = db;
    }

    /** Counts per outbox state, including the states that should normally be zero. */
    public Map<String, Object> outboxSummary() {
        Map<String, Object> summary = new LinkedHashMap<>();
        for (Map<String, Object> row : db.queryForList(
                "SELECT state, COUNT(*) AS n, MIN(created_at) AS oldest FROM token_outbox GROUP BY state")) {
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("count", ((Number) row.get("n")).longValue());
            entry.put("oldest", row.get("oldest"));
            summary.put(String.valueOf(row.get("state")), entry);
        }
        for (String state : new String[]{"PENDING", "SENDING", "SENT", "FAILED"}) {
            summary.putIfAbsent(state, zero());
        }
        summary.put("grantState", grantStateCounts());
        summary.put("deadLetters", db.queryForObject(
                "SELECT COUNT(*) FROM token_dead_letter WHERE state='NEW'", Long.class));
        return summary;
    }

    private Map<String, Object> zero() {
        Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("count", 0L);
        entry.put("oldest", null);
        return entry;
    }

    private Map<String, Object> grantStateCounts() {
        Map<String, Object> counts = new LinkedHashMap<>();
        counts.put("PENDING", 0L);
        counts.put("GRANTED", 0L);
        for (Map<String, Object> row : db.queryForList(
                "SELECT state, COUNT(*) AS n FROM token_grant GROUP BY state")) {
            counts.put(String.valueOf(row.get("state")), ((Number) row.get("n")).longValue());
        }
        return counts;
    }

    /** Outbox rows in one state, newest first. Payload is included: it is the evidence. */
    public List<Map<String, Object>> outboxRows(String state, int limit) {
        int capped = Math.max(1, Math.min(limit, 200));
        if (state == null || state.isEmpty()) {
            return db.queryForList(
                    "SELECT id,event_id,aggregate_id,event_type,state,attempts,next_attempt_at," +
                            "last_error,lease_owner,lease_until,created_at,sent_at,payload " +
                            "FROM token_outbox ORDER BY id DESC LIMIT ?", capped);
        }
        return db.queryForList(
                "SELECT id,event_id,aggregate_id,event_type,state,attempts,next_attempt_at," +
                        "last_error,lease_owner,lease_until,created_at,sent_at,payload " +
                        "FROM token_outbox WHERE state=? ORDER BY id DESC LIMIT ?", state, capped);
    }

    /**
     * Orders whose money was taken but whose quota has not been delivered.
     *
     * <p>{@code ageSeconds} is what turns this from a list into a diagnosis: a handful of
     * rows a second old is the pipeline working, one row an hour old is the pipeline stopped.
     */
    public Map<String, Object> pendingGrants(long stuckAfterSeconds) {
        List<Map<String, Object>> stuck = db.queryForList(
                "SELECT o.id AS orderId, o.user_id AS userId, o.paid_at, " +
                        "TIMESTAMPDIFF(SECOND, o.paid_at, NOW()) AS ageSeconds, " +
                        "x.state AS outboxState, x.attempts AS outboxAttempts, x.last_error AS outboxError " +
                        "FROM token_order o " +
                        "LEFT JOIN token_outbox x ON x.aggregate_id=o.id AND x.event_type='QUOTA_GRANT_REQUESTED' " +
                        "WHERE o.status='PAID' ORDER BY o.id DESC LIMIT 200");
        long nowStuck = 0;
        for (Map<String, Object> row : stuck) {
            Object age = row.get("ageSeconds");
            Boolean overdue = age != null && ((Number) age).longValue() >= stuckAfterSeconds;
            ((Map<String, Object>) row).put("stuck", overdue);
            if (Boolean.TRUE.equals(overdue)) {
                nowStuck++;
            }
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("count", stuck.size());
        result.put("stuckCount", nowStuck);
        result.put("thresholdSeconds", stuckAfterSeconds);
        result.put("rows", stuck);
        return result;
    }

    /**
     * The consistency questions, answered with offending ids.
     *
     * <h3>Historical data: why most checks are scoped by paid_at</h3>
     * Orders settled before V0.7 have a {@code MOCK_ORDER_GRANT} ledger row but no
     * {@code token_grant} row - that table did not exist. An unscoped "ledger row without a
     * grant row" check would therefore report every historical order as corrupt on the first
     * day after the upgrade, which is the fastest way to teach an operator to ignore the
     * report. {@code token_order.paid_at} is the discriminator: it is added by V0.7 and is
     * NULL for everything older.
     *
     * <h3>The seven questions</h3>
     * <ol>
     *   <li>paid but no outbox event - money taken, no message recorded. The worst case, and
     *       the one V0.7's design is supposed to make impossible.</li>
     *   <li>paid and an event exists, but it has been SENT for longer than the budget - the
     *       message was accepted by the broker and never applied.</li>
     *   <li>ledger row but the order is not settled - order status moved backwards.</li>
     *   <li>ledger row without a grant row (V0.7 era) - the consumer wrote one and not the
     *       other, so it cannot have been in one transaction.</li>
     *   <li>settled without a ledger row - a grant that moved the order but not the money.</li>
     *   <li>ledger row for an account that does not exist - unreachable by a grant that
     *       creates the account first, so a non-empty result means a write path was bypassed.</li>
     *   <li>balance versus ledger sum per (user, model) - the aggregate proof that everything
     *       above is either absent or has been compensated.</li>
     * </ol>
     *
     * <p>Duplicate grants are checked too, even though {@code uq_grant} and the CAS make them
     * impossible: a check that can never fail is what proves the constraint is still there.
     */
    public Map<String, Object> consistency(long stuckAfterSeconds) {
        // 1. Money taken, event never written.
        List<Long> paidWithoutOutboxEvent = ids(
                "SELECT o.id FROM token_order o " +
                        "LEFT JOIN token_outbox x ON x.aggregate_id=o.id AND x.event_type='QUOTA_GRANT_REQUESTED' " +
                        "WHERE o.status='PAID' AND o.paid_at IS NOT NULL AND x.id IS NULL");

        // 2. Event accepted by the broker, grant never applied, past the delivery budget.
        List<Long> sentButNotGranted = ids(
                "SELECT x.aggregate_id FROM token_outbox x JOIN token_order o ON o.id=x.aggregate_id " +
                        "WHERE x.state='SENT' AND o.status='PAID' " +
                        "AND x.sent_at < TIMESTAMPADD(SECOND, -" + Math.max(0L, stuckAfterSeconds) + ", NOW())");

        // 3. Ledger says granted, order says otherwise.
        List<Long> grantedNotPaid = ids(
                "SELECT t.business_id FROM token_transaction t JOIN token_order o ON o.id=t.business_id " +
                        "WHERE t.business_type='MOCK_ORDER_GRANT' AND o.status<>'MOCK_SETTLED'");

        // 4. V0.7-era ledger row without the matching grant record.
        List<Long> grantedWithoutGrantRow = ids(
                "SELECT t.business_id FROM token_transaction t JOIN token_order o ON o.id=t.business_id " +
                        "LEFT JOIN token_grant g ON g.order_id=t.business_id AND g.state='GRANTED' " +
                        "WHERE t.business_type='MOCK_ORDER_GRANT' AND o.paid_at IS NOT NULL AND g.order_id IS NULL");

        // 5. Settled with no ledger row (V0.7 era only).
        List<Long> settledWithoutLedger = ids(
                "SELECT o.id FROM token_order o LEFT JOIN token_transaction t " +
                        "ON t.business_id=o.id AND t.business_type='MOCK_ORDER_GRANT' " +
                        "WHERE o.status='MOCK_SETTLED' AND o.paid_at IS NOT NULL AND t.id IS NULL");

        // 6. Ledger row for (user, model) that has no account.
        List<String> ledgerWithoutAccount = strings(
                "SELECT DISTINCT CONCAT(t.user_id,':',t.model_id) FROM token_transaction t " +
                        "LEFT JOIN token_account a ON a.user_id=t.user_id AND a.model_id=t.model_id " +
                        "WHERE a.user_id IS NULL");

        // 7. Duplicate grants - impossible by construction, checked so the constraint is proven.
        List<Long> duplicateGrants = ids(
                "SELECT business_id FROM token_transaction WHERE business_type='MOCK_ORDER_GRANT' " +
                        "GROUP BY business_id HAVING COUNT(*)>1");

        List<Long> paidWithoutPayment = ids(
                "SELECT o.id FROM token_order o LEFT JOIN token_mock_payment p ON p.order_id=o.id " +
                        "WHERE o.status IN ('PAID','MOCK_SETTLED') AND p.order_id IS NULL");
        List<Long> paymentWithoutPaidOrder = ids(
                "SELECT p.order_id FROM token_mock_payment p JOIN token_order o ON o.id=p.order_id " +
                        "WHERE o.status NOT IN ('PAID','MOCK_SETTLED')");

        // A failed outbox row whose grant actually landed: the "unknown outcome" case the
        // attempt-exhaustion sweep produces. Not an error, but an operator must close it.
        List<Long> failedButGranted = ids(
                "SELECT x.aggregate_id FROM token_outbox x JOIN token_grant g ON g.order_id=x.aggregate_id " +
                        "WHERE x.state='FAILED' AND g.state='GRANTED'");

        List<Map<String, Object>> balanceDrift = db.queryForList(
                "SELECT a.user_id AS userId, a.model_id AS modelId, a.balance, " +
                        "COALESCE(SUM(t.delta),0) AS ledgerSum, a.balance - COALESCE(SUM(t.delta),0) AS drift " +
                        "FROM token_account a LEFT JOIN token_transaction t " +
                        "ON t.user_id=a.user_id AND t.model_id=a.model_id " +
                        "GROUP BY a.user_id, a.model_id, a.balance HAVING drift <> 0 LIMIT " + ID_LIMIT);

        boolean ok = grantedNotPaid.isEmpty() && grantedWithoutGrantRow.isEmpty()
                && settledWithoutLedger.isEmpty() && paidWithoutPayment.isEmpty()
                && paymentWithoutPaidOrder.isEmpty() && balanceDrift.isEmpty()
                && paidWithoutOutboxEvent.isEmpty() && ledgerWithoutAccount.isEmpty()
                && duplicateGrants.isEmpty();

        Map<String, Object> result = new LinkedHashMap<>();
        // ok is about "is anything broken that must not be", so the advisory lists
        // (sentButNotGranted, failedButGranted, staleReplays) do not flip it by themselves:
        // the first is a latency question answered by its own age, the second and third are
        // known transitional states that need a human decision, not a red light.
        result.put("ok", ok);
        result.put("paidWithoutOutboxEvent", paidWithoutOutboxEvent);
        result.put("sentButNotGranted", sentButNotGranted);
        result.put("grantedButOrderNotSettled", grantedNotPaid);
        result.put("grantedWithoutGrantRow", grantedWithoutGrantRow);
        result.put("settledWithoutLedger", settledWithoutLedger);
        result.put("ledgerWithoutAccount", ledgerWithoutAccount);
        result.put("duplicateGrants", duplicateGrants);
        result.put("paidWithoutPaymentRow", paidWithoutPayment);
        result.put("paymentRowForUnpaidOrder", paymentWithoutPaidOrder);
        result.put("failedButGranted", failedButGranted);
        result.put("balanceVsLedgerDrift", balanceDrift);
        result.put("staleReplays", staleReplays(stuckAfterSeconds));

        Map<String, Object> counts = new LinkedHashMap<>();
        counts.put("paidWithoutOutboxEvent", paidWithoutOutboxEvent.size());
        counts.put("sentButNotGranted", sentButNotGranted.size());
        counts.put("grantedButOrderNotSettled", grantedNotPaid.size());
        counts.put("grantedWithoutGrantRow", grantedWithoutGrantRow.size());
        counts.put("settledWithoutLedger", settledWithoutLedger.size());
        counts.put("ledgerWithoutAccount", ledgerWithoutAccount.size());
        counts.put("duplicateGrants", duplicateGrants.size());
        counts.put("paidWithoutPaymentRow", paidWithoutPayment.size());
        counts.put("paymentRowForUnpaidOrder", paymentWithoutPaidOrder.size());
        counts.put("failedButGranted", failedButGranted.size());
        counts.put("balanceVsLedgerDrift", balanceDrift.size());
        counts.put("staleReplays", ((List<?>) result.get("staleReplays")).size());
        result.put("counts", counts);
        result.put("thresholdSeconds", stuckAfterSeconds);
        return result;
    }

    public List<Map<String, Object>> deadLetters(String state, int limit) {
        int capped = Math.max(1, Math.min(limit, 200));
        if (state == null || state.isEmpty()) {
            return db.queryForList(
                    "SELECT id,event_id,order_id,error_type,error_message,attempts,state,received_at,replayed_at," +
                            "replay_owner,replay_claimed_at,last_replay_error " +
                            "FROM token_dead_letter ORDER BY id DESC LIMIT ?", capped);
        }
        return db.queryForList(
                "SELECT id,event_id,order_id,error_type,error_message,attempts,state,received_at,replayed_at," +
                        "replay_owner,replay_claimed_at,last_replay_error " +
                        "FROM token_dead_letter WHERE state=? ORDER BY id DESC LIMIT ?", state, capped);
    }

    public Map<String, Object> deadLetter(long id) {
        List<Map<String, Object>> rows = db.queryForList(
                "SELECT id,event_id,order_id,payload,error_type,error_message,attempts,state,received_at," +
                        "replay_owner,replay_claimed_at,last_replay_error " +
                        "FROM token_dead_letter WHERE id=?", id);
        return rows.isEmpty() ? null : rows.get(0);
    }

    /**
     * Claims the exclusive right to replay one dead letter, <em>before</em> publishing it.
     *
     * <h3>Why the claim comes first</h3>
     * V0.7.1 published first and made only the final state write conditional, which fixed the
     * audit trail but left the side effect: two operators clicking together both put a message
     * on the wire, and one of them was told 409 afterwards. The consumer absorbed the
     * duplicate, so nothing was corrupted - but "replay this one" is an operator command, and
     * a command that executes twice when it was issued once is not idempotent, however clean
     * the end state looks.
     *
     * <p>The consumer cannot defend this: it sees a replay and a broker redelivery as the same
     * thing. So the defence has to sit in front of the publish, on a durable row. That is what
     * this method is - a conditional UPDATE whose rowcount decides who may publish.
     *
     * <p>It is not a lock: no transaction is held across the publish, and nothing blocks. The
     * winner proceeds; the loser learns immediately that somebody else is mid-replay.
     *
     * @param owner who is claiming (admin id, or host#pid for a script)
     * @return true when this caller is the one that may publish
     */
    public boolean claimReplay(long id, String owner) {
        return db.update(
                "UPDATE token_dead_letter SET state='REPLAYING', replay_owner=?, " +
                        "replay_claimed_at=NOW(), last_replay_error=NULL " +
                        "WHERE id=? AND state='NEW'", owner, id) == 1;
    }

    /**
     * Closes a claimed replay after the broker confirmed the republish.
     *
     * <p>Conditional on the same owner: if the claim went stale and an operator reclaimed the
     * row, this process must not overwrite the new attempt's state with its own success.
     */
    public boolean finishReplay(long id, String owner) {
        return db.update(
                "UPDATE token_dead_letter SET state='REPLAYED', replayed_at=NOW(), " +
                        "replay_owner=NULL, last_replay_error=NULL " +
                        "WHERE id=? AND state='REPLAYING' AND replay_owner=?", id, owner) == 1;
    }

    /**
     * Returns a claimed replay to NEW when the publish itself failed.
     *
     * <p>This is the honest half of "claim first": a claim that cannot complete must give the
     * row back, or a broker outage would convert every dead letter into an unresolvable
     * REPLAYING row. Safe to do because a failed publish provably put nothing on the wire -
     * the confirm/return check ran before we got here.
     */
    public boolean abortReplay(long id, String owner, String error) {
        String message = error == null ? null : error.substring(0, Math.min(error.length(), 500));
        return db.update(
                "UPDATE token_dead_letter SET state='NEW', replay_owner=NULL, " +
                        "replay_claimed_at=NULL, last_replay_error=? " +
                        "WHERE id=? AND state='REPLAYING' AND replay_owner=?", message, id, owner) == 1;
    }

    /**
     * Dead letters whose replay claim never resolved - the crash case.
     *
     * <p>Listed rather than retried. A process that died between claim and publish may or may
     * not have published, and no local record can say which: the message is either in the
     * queue or it is not, and only the consumer's data answers that. Auto-reclaiming would
     * re-publish a message that may already be out, which is the duplicate the claim exists to
     * prevent - so the row waits for a human who has checked {@code token_grant} for the order.
     *
     * <p>Deliberately outside {@code ok}: an unresolved row is an approval item, not a
     * consistency violation, and a check that is always red is a check nobody reads.
     */
    public List<Map<String, Object>> staleReplays(long olderThanSeconds) {
        return db.queryForList(
                "SELECT id,event_id,order_id,replay_owner,replay_claimed_at," +
                        "TIMESTAMPDIFF(SECOND, replay_claimed_at, NOW()) AS age_seconds " +
                        "FROM token_dead_letter WHERE state='REPLAYING' " +
                        "AND replay_claimed_at < TIMESTAMPADD(SECOND, -" + Math.max(0L, olderThanSeconds) + ", NOW()) " +
                        "ORDER BY replay_claimed_at LIMIT " + ID_LIMIT);
    }

    /**
     * Clears a stale claim so the row can be replayed again - an explicit operator decision.
     *
     * <p>Only allowed from REPLAYING. It does not publish anything: it forgets that somebody
     * once tried, which is exactly the admission that the outcome is unknown and has been
     * judged safe to retry.
     */
    public boolean reclaimStale(long id) {
        return db.update(
                "UPDATE token_dead_letter SET state='NEW', replay_owner=NULL, " +
                        "replay_claimed_at=NULL, " +
                        "last_replay_error=CONCAT('RECLAIMED_FROM_STALE_CLAIM ', COALESCE(last_replay_error,'')) " +
                        "WHERE id=? AND state='REPLAYING'", id) == 1;
    }

    /**
     * Runs an id-returning consistency query.
     *
     * <p>Deliberately does NOT swallow SQL errors. A reconciliation endpoint whose check
     * query fails must not answer "consistent" - a false all-clear is strictly worse than a
     * 500, because the operator stops looking. An exception here surfaces as a failed
     * request and the alert fires.
     */
    private List<Long> ids(String sql) {
        return db.queryForList(sql + " LIMIT " + ID_LIMIT, Long.class);
    }

    /** Same contract as {@link #ids} for checks whose findings are not a single id. */
    private List<String> strings(String sql) {
        return db.queryForList(sql + " LIMIT " + ID_LIMIT, String.class);
    }
}
