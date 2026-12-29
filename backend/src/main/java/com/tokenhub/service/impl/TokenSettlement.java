package com.tokenhub.service.impl;

import com.tokenhub.mq.OutboxWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import javax.annotation.PostConstruct;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Mock payment for a quota package.
 *
 * <h3>V0.7: what moved and why</h3>
 * Before V0.7 this method did five things in one transaction: locked the order, credited
 * the balance, wrote the ledger row, wrote the payment row, and flipped the order to
 * MOCK_SETTLED. The quota was therefore delivered synchronously, inside the HTTP request.
 *
 * <p>That is now split. This method takes the money and records the intent to grant;
 * {@code QuotaGrantService} delivers the quota asynchronously after the outbox has been
 * published and consumed. The balance and the ledger are <b>no longer written here at all</b>,
 * and that is not an incidental refactor: if this method still credited the balance, then
 * the consumer would credit it a second time, giving every customer two grants per payment
 * and a reconciliation that never balances again.
 *
 * <p>The four writes that remain are exactly the outbox pattern:
 * <ol>
 *   <li>verify ownership and payment state (the {@code FOR UPDATE} lock),</li>
 *   <li>{@code UNPAID -> PAID},</li>
 *   <li>insert the payment record,</li>
 *   <li>insert the outbox event.</li>
 * </ol>
 * All four commit together or not at all. There is no window in which money is recorded
 * without an event, and no window in which an event exists for a payment that rolled back.
 *
 * <h3>Why PAID and MOCK_SETTLED are different states</h3>
 * {@code PAID} answers "was the money taken". {@code MOCK_SETTLED} answers "was the quota
 * delivered". They were the same value before, which meant a stuck grant was
 * indistinguishable from an unpaid order in every operator query, and the timeout-close job
 * had no way to tell "safe to close" from "already paid". Keeping them apart is what makes
 * {@code /admin/settlement/pending} a meaningful question.
 */
@Service
public class TokenSettlement {

    private static final Logger log = LoggerFactory.getLogger(TokenSettlement.class);

    /** Same ceiling the V0.6 synchronous path enforced, kept so behaviour is unchanged. */
    private static final long MAX = 9000000000000000L;

    /**
     * Benchmark switch: {@code async} (default, V0.7) or {@code sync} (V0.6 behaviour).
     *
     * <p>This exists for exactly one purpose - measuring the two settlement designs on the
     * same hardware, data and request mix, so the performance claims in the report are
     * measured rather than asserted. It is not a supported operating mode:
     *
     * <ul>
     *   <li>{@code sync} writes the balance and the ledger inside the payment transaction
     *       and does not write an outbox row, so there is no asynchronous counterpart that
     *       could double-credit. The two modes are mutually exclusive by construction, not
     *       by configuration discipline.</li>
     *   <li>It is announced loudly at startup, because a production deployment running it
     *       has silently given up the entire reliability property this module was built
     *       for.</li>
     * </ul>
     */
    @Value("${tokenhub.settlement.mode:async}")
    private String settlementMode;

    @PostConstruct
    void announceMode() {
        if (synchronous()) {
            log.warn("SETTLEMENT_MODE_SYNC active: balance is credited inside the payment transaction "
                    + "and NO outbox event is written. This is the V0.6 design and is intended for "
                    + "benchmarking only.");
        }
    }

    private boolean synchronous() {
        return "sync".equalsIgnoreCase(settlementMode);
    }

    private final JdbcTemplate db;
    private final OutboxWriter outbox;

    public TokenSettlement(JdbcTemplate db, OutboxWriter outbox) {
        this.db = db;
        this.outbox = outbox;
    }

    @Transactional(rollbackFor = Exception.class, timeout = 15)
    public Map<String, Object> pay(long user, long order) {
        // ① Lock the order. Same first statement as QuotaGrantService.grant and
        //    TokenOrderCloseService.closeTimeout, which is what makes the three mutually
        //    exclusive on one row without any application-level lock.
        List<Map<String, Object>> rows = db.queryForList(
                "SELECT model_id,amount_cents,token_count,status FROM token_order WHERE id=? AND user_id=? FOR UPDATE",
                order, user);
        if (rows.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "没有可模拟结算的额度订单");
        }
        Map<String, Object> row = rows.get(0);
        String status = (String) row.get("status");

        // ② Already granted. Replay returns the full receipt, including the balance the
        //    consumer applied. This is the "duplicate payment request" answer and it must be
        //    byte-identical to the original success, otherwise a retrying client sees a
        //    different shape and concludes something changed.
        if ("MOCK_SETTLED".equals(status)) {
            return settledReceipt(order, user);
        }
        // ③ Paid but the grant has not landed yet. Return the accepted receipt again.
        //    No second outbox row is written: the payment row already exists and the order is
        //    already PAID, so there is nothing left to record.
        if ("PAID".equals(status)) {
            return acceptedReceipt(order, row);
        }
        // CLOSED is checked explicitly so the caller gets a message that names the real
        // reason. It falls through to the generic 409 below anyway, but "closed by timeout"
        // and "missing model snapshot" need different operator reactions.
        if ("CLOSED".equals(status)) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "订单已超时关闭，不能再支付");
        }
        if (!"UNPAID".equals(status) || row.get("model_id") == null) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "订单缺少可信模型快照或不可结算");
        }

        long model = n(row, "model_id"), amount = n(row, "amount_cents"), delta = n(row, "token_count");
        if (delta < 1 || delta > 1000000000000L || amount < 0 || amount > 1000000000L) {
            throw new IllegalStateException("Invalid order snapshot");
        }
        if (delta > MAX) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "额度数量超出账户上限");
        }

        if (synchronous()) {
            return paySynchronously(order, user, model, amount, delta);
        }

        // ④ Take the money: UNPAID -> PAID. The status predicate is the compare-and-swap
        //    that makes this happen exactly once even under concurrent requests; the FOR
        //    UPDATE above already serialises them, so a 0 here is a genuine bug.
        int moved = db.update(
                "UPDATE token_order SET status='PAID', paid_at=CURRENT_TIMESTAMP " +
                        "WHERE id=? AND user_id=? AND status='UNPAID'",
                order, user);
        if (moved != 1) {
            throw new IllegalStateException("PAY_LOST_RACE order=" + order);
        }

        // ⑤ Payment record. Exactly one row per order - its primary key guarantees it, and
        //    the consumer uses it to prove the grant request is legitimate rather than forged.
        check(db.update("INSERT INTO token_mock_payment(order_id,amount_cents) VALUES(?,?)", order, amount));

        // ⑥ The outbox event, in this same transaction. Propagation.MANDATORY on the writer
        //    means this cannot silently commit on its own.
        String eventId = outbox.appendQuotaGrantRequested(order, user, model, delta, amount);

        Map<String, Object> receipt = acceptedReceipt(order, row);
        receipt.put("eventId", eventId);
        return receipt;
    }

    /**
     * The V0.6 design, preserved verbatim for benchmarking: money, balance and ledger in one
     * transaction, quota delivered before the response is written.
     *
     * <p>It is kept byte-for-byte in spirit (same order of writes, same ceiling check, same
     * receipt shape) because a benchmark that compares a re-imagined V0.6 against V0.7 would
     * measure the rewrite rather than the architecture. The only addition is the
     * {@code token_grant} row: without it this mode would look inconsistent to
     * {@code /admin/settlement/consistency} for reasons that have nothing to do with the
     * comparison.
     */
    private Map<String, Object> paySynchronously(long order, long user, long model, long amount, long delta) {
        int moved = db.update(
                "UPDATE token_order SET status='MOCK_SETTLED', paid_at=CURRENT_TIMESTAMP, " +
                        "settled_at=CURRENT_TIMESTAMP WHERE id=? AND user_id=? AND status='UNPAID'",
                order, user);
        if (moved != 1) {
            throw new IllegalStateException("PAY_LOST_RACE order=" + order);
        }
        check(db.update("INSERT INTO token_mock_payment(order_id,amount_cents) VALUES(?,?)", order, amount));

        db.update("INSERT INTO token_account(user_id,model_id) VALUES(?,?) " +
                "ON DUPLICATE KEY UPDATE model_id=model_id", user, model);
        Map<String, Object> account = db.queryForMap(
                "SELECT balance,frozen FROM token_account WHERE user_id=? AND model_id=? FOR UPDATE", user, model);
        long before = ((Number) account.get("balance")).longValue();
        long frozen = ((Number) account.get("frozen")).longValue();
        if (before > MAX - frozen - delta) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "额度数量超出账户上限");
        }
        long after = before + delta;
        check(db.update("UPDATE token_account SET balance=? WHERE user_id=? AND model_id=?", after, user, model));
        check(db.update(
                "INSERT INTO token_transaction(user_id,model_id,business_type,business_id,delta,before_balance,after_balance) " +
                        "VALUES(?,?,'MOCK_ORDER_GRANT',?,?,?,?)", user, model, order, delta, before, after));
        db.update("INSERT INTO token_grant(order_id,event_id,user_id,model_id,token_count,state,attempts,granted_at) " +
                        "VALUES(?,?,?,?,?,'GRANTED',1,NOW()) " +
                        "ON DUPLICATE KEY UPDATE state='GRANTED', granted_at=NOW()",
                order, "SYNC-" + order, user, model, delta);

        Map<String, Object> receipt = new LinkedHashMap<>();
        receipt.put("orderId", String.valueOf(order));
        receipt.put("amountCents", String.valueOf(amount));
        receipt.put("modelId", String.valueOf(model));
        receipt.put("tokenCount", String.valueOf(delta));
        receipt.put("balanceAfter", String.valueOf(after));
        receipt.put("status", "MOCK_SETTLED");
        receipt.put("grantStatus", "GRANTED");
        return receipt;
    }

    /**
     * Receipt for an accepted payment whose grant has not been applied yet.
     *
     * <p>Deliberately carries no {@code balanceAfter}: the balance is not knowable at this
     * point, and inventing one (e.g. the pre-grant balance) would be a lie that a client
     * could reasonably cache. {@code grantStatus} is the honest answer to "what happens
     * next".
     */
    private Map<String, Object> acceptedReceipt(long order, Map<String, Object> row) {
        Map<String, Object> receipt = new LinkedHashMap<>();
        receipt.put("orderId", String.valueOf(order));
        receipt.put("amountCents", String.valueOf(n(row, "amount_cents")));
        receipt.put("modelId", String.valueOf(n(row, "model_id")));
        receipt.put("tokenCount", String.valueOf(n(row, "token_count")));
        receipt.put("status", "PAID");
        receipt.put("grantStatus", "PENDING");
        return receipt;
    }

    /** Receipt once the consumer has applied the grant. Balance is now a fact. */
    private Map<String, Object> settledReceipt(long order, long user) {
        return db.queryForMap(
                "SELECT CAST(p.order_id AS CHAR) AS orderId,CAST(p.amount_cents AS CHAR) AS amountCents," +
                        "CAST(t.model_id AS CHAR) AS modelId,CAST(t.delta AS CHAR) AS tokenCount," +
                        "CAST(t.after_balance AS CHAR) AS balanceAfter,p.created_at AS settledAt," +
                        "'MOCK_SETTLED' AS status,'GRANTED' AS grantStatus " +
                        "FROM token_mock_payment p JOIN token_transaction t " +
                        "ON t.business_id=p.order_id AND t.business_type='MOCK_ORDER_GRANT' " +
                        "WHERE p.order_id=? AND t.user_id=?", order, user);
    }

    private static void check(int n) {
        if (n != 1) {
            throw new IllegalStateException("Unexpected settlement row count");
        }
    }

    private static long n(Map<String, Object> map, String key) {
        return ((Number) map.get(key)).longValue();
    }
}
