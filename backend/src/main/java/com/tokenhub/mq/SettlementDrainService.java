package com.tokenhub.mq;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Synchronously applies the grants that the asynchronous path has not delivered yet.
 *
 * <h3>Why this exists instead of a SQL script</h3>
 * Downgrading a deployment means removing the outbox tables, and any order left in
 * {@code PAID} is "money taken, quota not delivered". The tempting one-liner is
 *
 * <pre>UPDATE token_order SET status='MOCK_SETTLED' WHERE status='PAID';</pre>
 *
 * which is a lie: it marks a grant as delivered without crediting anything, so the order
 * reconciles clean afterwards and the customer never gets their tokens. The equally
 * tempting {@code SET status='UNPAID'} is worse - it re-opens a paid order for a second
 * payment.
 *
 * <p>A correct drain has to credit the balance, write the ledger row and flip the status
 * together. That is exactly what {@link QuotaGrantService#grant} already does, with the
 * same three idempotency gates, so this class does not re-implement it - it calls it once
 * per stuck order. Each call is its own transaction: a single bad order cannot roll back
 * the other 999, and re-running the drain after a partial failure is safe because a
 * granted order returns {@code ALREADY_GRANTED}.
 *
 * <h3>What it is not</h3>
 * This is not a second write path. It produces the same rows, through the same method,
 * with the same constraints, as the consumer. The only difference is the caller: an
 * operator instead of a message. It is also not required for normal operation - a healthy
 * system has nothing to drain, and the endpoint returns zero counts.
 */
@Service
public class SettlementDrainService {

    private static final Logger log = LoggerFactory.getLogger(SettlementDrainService.class);

    private final JdbcTemplate db;
    private final QuotaGrantService grants;

    public SettlementDrainService(JdbcTemplate db, QuotaGrantService grants) {
        this.db = db;
        this.grants = grants;
    }

    /**
     * Grants every order that has been {@code PAID} for at least {@code minAgeSeconds}.
     *
     * <p>The age filter matters: draining an order that was paid 100ms ago would race the
     * consumer for it. Both would be correct (the CAS makes one of them a no-op) but the
     * operator would see a "granted by drain" record for an order that was about to be
     * granted normally, which muddies the audit trail.
     */
    public Map<String, Object> drain(int limit, long minAgeSeconds) {
        int capped = Math.max(1, Math.min(limit, 500));
        List<Map<String, Object>> stuck = db.queryForList(
                "SELECT o.id AS orderId, o.user_id AS userId, o.model_id AS modelId, " +
                        "o.token_count AS tokenCount, o.amount_cents AS amountCents, " +
                        "x.event_id AS eventId, " +
                        "TIMESTAMPDIFF(SECOND, o.paid_at, NOW()) AS ageSeconds " +
                        "FROM token_order o " +
                        "LEFT JOIN token_outbox x ON x.aggregate_id=o.id AND x.event_type='QUOTA_GRANT_REQUESTED' " +
                        "WHERE o.status='PAID' " +
                        "AND (o.paid_at IS NULL OR TIMESTAMPDIFF(SECOND, o.paid_at, NOW()) >= ?) " +
                        "ORDER BY o.id LIMIT ?",
                Math.max(0L, minAgeSeconds), capped);

        int granted = 0;
        int already = 0;
        int failed = 0;
        long maxAge = 0;
        List<Map<String, Object>> failures = new ArrayList<>();

        for (Map<String, Object> row : stuck) {
            long orderId = longOf(row.get("orderId"));
            long age = longOf(row.get("ageSeconds"));
            maxAge = Math.max(maxAge, age);
            // The stored event id is reused when it exists so that the grant row points at
            // the same event the outbox recorded - replaying the message later must then be
            // recognised as the same business event, not a second one.
            String eventId = row.get("eventId") == null
                    ? "DRAIN-" + orderId + "-" + UUID.randomUUID().toString().substring(0, 8)
                    : String.valueOf(row.get("eventId"));

            QuotaGrantEvent event = new QuotaGrantEvent(
                    eventId, orderId, longOf(row.get("userId")), longOf(row.get("modelId")),
                    longOf(row.get("tokenCount")), longOf(row.get("amountCents")),
                    System.currentTimeMillis());
            try {
                QuotaGrantService.Outcome outcome = grants.grant(event);
                if (outcome == QuotaGrantService.Outcome.GRANTED) {
                    granted++;
                    db.update("UPDATE token_grant SET drained_at=NOW() WHERE order_id=? AND drained_at IS NULL",
                            orderId);
                } else {
                    already++;
                }
            } catch (Exception e) {
                failed++;
                Map<String, Object> failure = new LinkedHashMap<>();
                failure.put("orderId", orderId);
                failure.put("error", String.valueOf(e.getMessage()));
                failures.add(failure);
                log.error("SETTLEMENT_DRAIN_FAILED order={} error={}", orderId, e.toString());
            }
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("candidates", stuck.size());
        result.put("granted", granted);
        result.put("alreadyGranted", already);
        result.put("failed", failed);
        result.put("oldestAgeSeconds", maxAge);
        result.put("failures", failures);
        log.warn("SETTLEMENT_DRAIN candidates={} granted={} already={} failed={} oldestAge={}s",
                stuck.size(), granted, already, failed, maxAge);
        return result;
    }

    /** PAID orders remaining, i.e. the number that still blocks a schema downgrade. */
    public long remaining() {
        Long count = db.queryForObject(
                "SELECT COUNT(*) FROM token_order WHERE status='PAID'", Long.class);
        return count == null ? 0L : count;
    }

    private static long longOf(Object value) {
        return value == null ? 0L : ((Number) value).longValue();
    }
}
