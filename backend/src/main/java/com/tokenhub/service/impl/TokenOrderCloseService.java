package com.tokenhub.service.impl;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Map;

import static com.tokenhub.service.impl.TokenCatalogService.num;

/**
 * Closes orders that were created but never paid (T2 / P0-4).
 *
 * <p>Before this class, an {@code UNPAID} order held its stock forever: the unit
 * was gone from MySQL and from Redis, the user could not buy again because of
 * {@code uq_user_activity}, and nothing ever released it. Two activities already
 * showed the damage at audit time (activity 3 and 7).
 *
 * <p>Design: {@code docs/T2-超时关单设计方案.md}. The parts that matter:
 *
 * <ul>
 *   <li><b>One local transaction</b> covers order status, the MySQL stock refund and
 *       the compensation-task row. Only Redis is left to the task table, which is
 *       exactly what the task table is for. There is therefore no reachable state
 *       like "closed but stock not restored".</li>
 *   <li><b>Fail fast on refund</b> ({@code stock<initial_stock} / version mismatch):
 *       the order stays {@code UNPAID}, which is a visible anomaly someone can query.
 *       The alternative — close first, refund later — turns it into an invisible
 *       ledger error that only shows up as an unexplained audit difference.</li>
 *   <li><b>Condition updates everywhere</b> ({@code WHERE status='UNPAID'},
 *       {@code WHERE stock<initial_stock}) so a concurrent {@code pay()} wins or
 *       loses cleanly instead of both writing.</li>
 * </ul>
 */
@Slf4j
@Service
public class TokenOrderCloseService {

    /** Result of one close attempt. Callers log; they do not branch on most of these. */
    public enum Outcome {
        /** Order is now CLOSED and a compensation task exists. */
        CLOSED,
        /** Already CLOSED earlier — idempotent, nothing written. */
        ALREADY_CLOSED,
        /** Not old enough yet. */
        NOT_EXPIRED,
        /** Paid (MOCK_SETTLED): a paid order must never be closed by the timeout job. */
        NOT_CLOSABLE,
        /** No such order. */
        NOT_FOUND
    }

    private final JdbcTemplate db;
    private final long payTimeoutSeconds;

    public TokenOrderCloseService(JdbcTemplate db,
                                 @Value("${tokenhub.orders.pay-timeout-seconds:900}") long payTimeoutSeconds) {
        this.db = db;
        this.payTimeoutSeconds = payTimeoutSeconds;
    }

    public long getPayTimeoutSeconds() {
        return payTimeoutSeconds;
    }

    /**
     * Candidate ids, oldest first.
     *
     * <p>{@code ORDER BY create_time,id} matches {@code ix_order_status_created}
     * (status, create_time, id) so the scan stops after {@code limit} rows instead
     * of sorting the whole UNPAID set.
     *
     * <p>This is only a <em>candidate</em> list. Age is re-checked inside the
     * transaction because the scan happens outside any snapshot the close will use.
     */
    public List<Long> dueIds(int limit) {
        return db.queryForList(
                "SELECT id FROM token_order WHERE status='UNPAID' " +
                "AND create_time < TIMESTAMPADD(SECOND, ?, NOW()) " +
                "ORDER BY create_time,id LIMIT ?",
                Long.class, -payTimeoutSeconds, limit);
    }

    @Transactional(rollbackFor = Exception.class, timeout = 15)
    public Outcome closeTimeout(long orderId) {
        // ① Lock the order row. This is the only mutual-exclusion point with pay(),
        //    which starts with the same "SELECT ... FOR UPDATE" on the same row.
        //    Deliberately no status filter here: we lock first, then decide, so the
        //    decision cannot be based on a value that changes underneath us.
        List<Map<String, Object>> rows = db.queryForList(
                "SELECT activity_id, activity_version, status FROM token_order WHERE id=? FOR UPDATE",
                orderId);
        if (rows.isEmpty()) return Outcome.NOT_FOUND;

        Map<String, Object> row = rows.get(0);
        String status = (String) row.get("status");
        if ("CLOSED".equals(status)) return Outcome.ALREADY_CLOSED;
        if (!"UNPAID".equals(status)) return Outcome.NOT_CLOSABLE;

        // ② Re-check age inside the transaction: the scanner's list may be seconds old.
        Long ageSeconds = db.queryForObject(
                "SELECT TIMESTAMPDIFF(SECOND, create_time, NOW()) FROM token_order WHERE id=?",
                Long.class, orderId);
        if (ageSeconds == null || ageSeconds < payTimeoutSeconds) return Outcome.NOT_EXPIRED;

        long activity = num(row, "activity_id"), version = num(row, "activity_version");

        // ③ Refund MySQL stock. The version guard rejects an activity that was
        //    re-published in the meantime (its own initial stock / Redis snapshot
        //    are a different world); stock<initial_stock rejects a double refund.
        int restored = db.update(
                "UPDATE seckill_activity SET stock=stock+1 WHERE id=? AND version=? AND stock<initial_stock",
                activity, version);
        if (restored != 1) {
            // Deliberate rollback. See the class comment: a visible stuck order beats
            // an invisible wrong number. The scheduler will retry and log again.
            throw new IllegalStateException(
                    "CLOSE_STOCK_RESTORE_FAILED order=" + orderId + " activity=" + activity + " version=" + version);
        }

        // ④ Close the order. Must be exactly 1 row; 0 would mean we lost a race that
        //    the FOR UPDATE above should have made impossible -> a real bug, so fail.
        int closed = db.update(
                "UPDATE token_order SET status='CLOSED', closed_at=CURRENT_TIMESTAMP, close_reason=? " +
                "WHERE id=? AND status='UNPAID'",
                "PAYMENT_TIMEOUT", orderId);
        if (closed != 1) throw new IllegalStateException("CLOSE_LOST_RACE order=" + orderId);

        // ⑤ Persist the debt in the same transaction: "closed" implies "a release task
        //    exists". If the insert were after commit, a crash in between would close
        //    the order and lose the Redis release forever.
        //    A duplicate key can only be an ORDER_CLOSE_RELEASE row from an earlier
        //    attempt of this same transaction (rolled back) — A-class tasks cannot
        //    exist for an order that exists — so keeping the existing row is correct.
        db.update("INSERT INTO token_stock_task(order_id, task_type) VALUES(?, 'ORDER_CLOSE_RELEASE') " +
                  "ON DUPLICATE KEY UPDATE task_type=task_type", orderId);

        return Outcome.CLOSED;
    }
}
