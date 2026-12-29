package com.tokenhub.mq;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static com.tokenhub.mq.RabbitNames.EXCHANGE_EVENTS;
import static com.tokenhub.mq.RabbitNames.HEADER_RETRY;
import static com.tokenhub.mq.RabbitNames.RK_GRANT;

/**
 * Reliable delivery of outbox rows to RabbitMQ.
 *
 * <h3>The contract</h3>
 * At-least-once. A row is published, and published again, until the database says
 * it is done. Duplicates are expected and are the consumer's problem - which is
 * exactly the right place for them, because only the consumer knows what "already
 * applied" means for its own data.
 *
 * <h3>What counts as "delivered"</h3>
 * Three things, all required, in this order:
 * <ol>
 *   <li>Publisher Confirm returned {@code ack} - the broker owns the frame.</li>
 *   <li>The message was <b>not</b> returned - a {@code basic.return} means the exchange
 *       had no queue bound to the routing key. The broker still confirmed in that case,
 *       so confirm alone would report success for a message that was thrown away.</li>
 *   <li>The follow-up UPDATE that stamps SENT committed.</li>
 * </ol>
 *
 * <h3>The crash window that cannot be closed, and how it is paid for</h3>
 * Between (2) and (3) the process can die. The message is then in RabbitMQ and the row
 * is still {@code SENDING}. No design can make those two writes atomic - they are in
 * different systems - so the only choice is which side to fail towards:
 *
 * <ul>
 *   <li>Stamp SENT first, then publish: a crash in between loses the message forever.
 *       Unrecoverable, and invisible.</li>
 *   <li>Publish first, then stamp: a crash in between delivers the message twice.
 *       Recoverable, because the consumer deduplicates.</li>
 * </ul>
 *
 * This class takes the second option. The row left in {@code SENDING} has a lease that
 * expires; {@link #recoverExpiredLeases()} returns it to {@code PENDING} and it is
 * published again. The duplicate is absorbed by the consumer's order-status CAS and by
 * {@code token_transaction.uq_grant}. That is the entire point of "at-least-once plus
 * idempotent consumer", and it is cheaper than a distributed transaction.
 *
 * <h3>Multi-instance safety</h3>
 * Claiming is one conditional UPDATE whose WHERE clause restates every condition the
 * candidate SELECT relied on. Two dispatchers racing on the same row both run it;
 * exactly one sees {@code rowcount=1}. The loser simply moves on. There is no lock to
 * leak and no coordinator to fail.
 *
 * <h3>Fencing: why lease_owner is not enough</h3>
 * {@code lease_owner} identifies the <em>process</em>, not the <em>attempt</em>. A row
 * can be claimed, lose its lease, be recovered, and be claimed again by the same
 * process - the owner string is then identical for both attempts, so a write from the
 * abandoned one would satisfy {@code WHERE lease_owner=?} just as well as the live one.
 * Under the audit that produced V0.7.1 that was not observed to corrupt any state (the
 * state column happens to serialise most of the interleavings), but it makes "which
 * attempt wrote this" unanswerable, and it makes the STAMP_LOST log ambiguous.
 *
 * <p>{@code lease_epoch} fixes that: every claim and every recovery increments it, so
 * a writer that captured epoch 7 can never write again once anyone else has touched
 * the row. All three result writes (SENT, retry-PENDING, archive-FAILED) carry
 * {@code AND lease_epoch=?}. A conditional write that affects 0 rows is not an error -
 * it means another attempt owns the row now - but it is logged, because it is the only
 * observable evidence that the fence fired.
 */
@Service
public class OutboxDispatcher {

    private static final Logger log = LoggerFactory.getLogger(OutboxDispatcher.class);

    private final JdbcTemplate db;
    private final RabbitTemplate rabbit;

    /**
     * Identity used as the lease owner. Hostname + pid + random suffix: unique per
     * process, and recognisable in a log when an operator is staring at a suspicious
     * {@code lease_owner} value.
     */
    private final String instanceId = buildInstanceId();

    @Value("${tokenhub.outbox.enabled:true}")
    private boolean enabled;

    @Value("${tokenhub.outbox.batch-size:50}")
    private int batchSize;

    @Value("${tokenhub.outbox.lease-seconds:30}")
    private int leaseSeconds;

    @Value("${tokenhub.outbox.max-attempts:10}")
    private int maxAttempts;

    @Value("${tokenhub.outbox.confirm-timeout-ms:5000}")
    private long confirmTimeoutMs;

    @Value("${tokenhub.outbox.initial-backoff-seconds:2}")
    private int initialBackoffSeconds;

    @Value("${tokenhub.outbox.max-backoff-seconds:300}")
    private int maxBackoffSeconds;

    /**
     * Upper bound on batches delivered in one tick. The point of the bound is not
     * correctness - every batch is independently leased and fenced - but that the
     * scheduler thread must not be monopolised: other {@code @Scheduled} work shares it.
     */
    @Value("${tokenhub.outbox.max-batches-per-tick:20}")
    private int maxBatchesPerTick;

    /**
     * Wall-clock budget for one catch-up cycle, checked between batches.
     *
     * <p>Must stay well below {@code lease-seconds}: a batch that runs past the lease of an
     * earlier batch in the same cycle would let the sweep hand a live row to a second
     * sender. 2s against a 30s lease has an order of magnitude of slack, and the startup
     * assertion below refuses any configuration that loses it.
     */
    @Value("${tokenhub.outbox.max-catch-up-ms:2000}")
    private long maxCatchUpMs;

    public OutboxDispatcher(JdbcTemplate db, RabbitTemplate outboxRabbitTemplate) {
        this.db = db;
        // Injected by name so this is the confirm/return-enabled template, not the
        // auto-configured default one.
        this.rabbit = outboxRabbitTemplate;
    }

    public String getInstanceId() {
        return instanceId;
    }

    /**
     * Refuses a configuration in which one catch-up cycle could outlive its own leases.
     *
     * <p>Cheap to check, and the failure mode it prevents is invisible in production: the
     * only symptom would be duplicate deliveries under backlog, which look exactly like the
     * duplicates a crash produces.
     */
    @PostConstruct
    void validateCatchUpBudget() {
        long leaseMs = TimeUnit.SECONDS.toMillis(leaseSeconds);
        if (maxCatchUpMs <= 0 || maxBatchesPerTick <= 0) {
            throw new IllegalStateException("OUTBOX_BAD_CATCH_UP maxBatchesPerTick=" + maxBatchesPerTick
                    + " maxCatchUpMs=" + maxCatchUpMs + " - both must be positive");
        }
        if (maxCatchUpMs * 4L > leaseMs) {
            throw new IllegalStateException("OUTBOX_BAD_CATCH_UP maxCatchUpMs=" + maxCatchUpMs
                    + " is not comfortably below lease-seconds=" + leaseSeconds
                    + " - a cycle could outlive the lease it granted");
        }
    }

    // ------------------------------------------------------------------ schedule

    /**
     * One delivery cycle: sweep, then deliver until the table is empty or the budget runs out.
     *
     * <h3>Why the inner loop exists</h3>
     * The scheduling used to be "one batch, then wait {@code poll-interval}ms". With a
     * 1000ms interval and a 50 row batch that caps delivery at 50 rows/second no matter
     * how empty the pipeline is, and V0.7.1 measured exactly that: 500 rows took 15.7s,
     * in bursts of exactly 50, with the consumer idle 59% of the time while rows were
     * still queued.
     *
     * <p>The wait only has a purpose when there is nothing to send: it is how an idle
     * system avoids scanning the table in a tight loop. So the wait is now conditional -
     * if a batch came back full, the next one is fetched immediately; if it came back
     * short or empty, the table is drained and the tick returns, letting {@code fixedDelay}
     * do its job. The result is identical when idle (one scan per interval) and limited
     * only by the broker and the consumer when backlogged.
     *
     * <h3>What the loop does not change</h3>
     * Every batch still claims rows one at a time with the same conditional UPDATE, the
     * same {@code attempts<cap} predicate, the same {@code lease_epoch} fence and the same
     * backoff/archive paths. Concurrency is unchanged (one tick at a time), so the loop
     * cannot introduce a race that a shorter tick did not already have. The only new
     * hazard is a cycle outliving a lease, which {@link #validateCatchUpBudget()} rules out
     * at startup and {@code max-catch-up-ms} bounds at runtime.
     *
     * <p>Both phases are individually guarded: a failure in the sweep must not prevent
     * delivery, and a failure while delivering one row must not abandon the rest of the
     * batch. Exceptions escaping a {@code @Scheduled} method are logged and the next
     * tick still runs, but swallowing them here keeps the tick's own work intact.
     */
    @Scheduled(fixedDelayString = "${tokenhub.outbox.poll-interval-ms:1000}",
               initialDelayString = "${tokenhub.outbox.initial-delay-ms:3000}")
    public void tick() {
        if (!enabled) {
            return;
        }
        long tickStart = System.nanoTime();
        try {
            recoverExpiredLeases();
        } catch (Exception e) {
            log.warn("OUTBOX_LEASE_SWEEP_FAILED error={}", e.toString());
        }
        try {
            archiveExhausted();
        } catch (Exception e) {
            log.warn("OUTBOX_EXHAUST_SWEEP_FAILED error={}", e.toString());
        }

        Tally total = new Tally();
        int batches = 0;
        long deadline = tickStart + TimeUnit.MILLISECONDS.toNanos(maxCatchUpMs);
        try {
            while (batches < maxBatchesPerTick) {
                Tally batch = new Tally();
                dispatchBatch(batch);
                total.add(batch);
                batches++;
                // Empty: nothing is due. One scan per interval is the idle cost we want.
                if (batch.selected == 0) {
                    break;
                }
                // Short batch: the due set is exhausted. Another scan would return nothing.
                if (batch.selected < batchSize) {
                    break;
                }
                if (System.nanoTime() >= deadline) {
                    log.warn("OUTBOX_CATCH_UP_BUDGET_EXHAUSTED batches={} maxBatchesPerTick={} maxCatchUpMs={}",
                            batches, maxBatchesPerTick, maxCatchUpMs);
                    break;
                }
            }
        } catch (Exception e) {
            log.warn("OUTBOX_DISPATCH_FAILED batches={} error={}", batches, e.toString());
        }

        if (total.selected > 0) {
            log.info("OUTBOX_TICK batches={} selected={} published={} scanMs={} claimMs={} confirmMs={} stampMs={} totalMs={}",
                    batches, total.selected, total.published,
                    millis(total.scanNanos), millis(total.claimNanos),
                    millis(total.confirmNanos), millis(total.stampNanos),
                    millis(System.nanoTime() - tickStart));
        }
    }

    /** Accumulates one cycle's work, so a single log line can explain where the time went. */
    private static final class Tally {
        int selected;
        int published;
        long scanNanos;
        long claimNanos;
        long confirmNanos;
        long stampNanos;

        void add(Tally other) {
            selected += other.selected;
            published += other.published;
            scanNanos += other.scanNanos;
            claimNanos += other.claimNanos;
            confirmNanos += other.confirmNanos;
            stampNanos += other.stampNanos;
        }
    }

    private static long millis(long nanos) {
        return TimeUnit.NANOSECONDS.toMillis(nanos);
    }

    // ------------------------------------------------------------------ recovery

    /**
     * Returns rows whose sender died mid-flight to the pending pool.
     *
     * <p>A lease that has expired proves only that the previous owner did not report a
     * result. It says nothing about whether the message reached the broker, so the row
     * is treated as "not known to be delivered" and published again. This is where the
     * deliberately-accepted duplicate comes from.
     *
     * <p>{@code lease_epoch+1} is the important part: it invalidates the abandoned
     * attempt <em>before</em> anybody re-claims the row. Without it there is a window in
     * which the old writer could still stamp SENT on a row that the sweep has already
     * decided to republish.
     *
     * @return number of rows released
     */
    public int recoverExpiredLeases() {
        int released = db.update(
                "UPDATE token_outbox SET state='PENDING', lease_owner=NULL, lease_until=NULL, " +
                        "lease_epoch=lease_epoch+1, " +
                        "next_attempt_at=NOW(), " +
                        "last_error='LEASE_EXPIRED: previous attempt reported no result' " +
                        "WHERE state='SENDING' AND (lease_until IS NULL OR lease_until < NOW())");
        if (released > 0) {
            log.warn("OUTBOX_LEASE_RECOVERED count={} owner={}", released, instanceId);
        }
        return released;
    }

    /**
     * Archives rows that have used up their attempt budget while still PENDING.
     *
     * <p>This sweep is what makes the retry bound hold under a crash loop. {@code
     * recordFailure} archives a row when an attempt <em>fails</em>, but a process that is
     * killed between claiming and reporting never runs that path - it only burns an
     * attempt (the counter is incremented at claim time). Without this sweep such a row
     * would be claimed and published forever: every crash costs an attempt that nobody
     * ever checks against the cap.
     *
     * <p>The row is archived as FAILED rather than SENT even though an unknown number of
     * the attempts may have actually reached the broker. {@code FAILED} means "a human
     * must decide", which is exactly true here, and the reconciliation report pairs it
     * with {@code token_grant} so the operator can see whether the quota landed anyway.
     */
    public int archiveExhausted() {
        int archived = db.update(
                "UPDATE token_outbox SET state='FAILED', lease_owner=NULL, lease_until=NULL, " +
                        "last_error=CONCAT('ATTEMPTS_EXHAUSTED after ', attempts, " +
                        "' claim(s); outcome of the last attempt unknown (sender likely died)') " +
                        "WHERE state='PENDING' AND attempts>=?",
                maxAttempts);
        if (archived > 0) {
            log.error("OUTBOX_ATTEMPTS_EXHAUSTED count={} cap={}", archived, maxAttempts);
        }
        return archived;
    }

    // ------------------------------------------------------------------ dispatch

    /** Publishes up to {@code batch-size} due rows and reports how many went out. */
    public int dispatchDue() {
        return dispatchBatch(new Tally()).published;
    }

    /**
     * One batch: select, claim in bulk, publish pipelined, stamp in bulk.
     *
     * <h3>Why the statements are batched</h3>
     * V0.7.2 measured the single-row loop at ~13ms per row (claim 5.2ms, confirm 3.4ms,
     * stamp 4.2ms), which capped delivery at ~58 rows/s - below the consumer's 83/s, so the
     * consumer spent its time starved rather than granting. The three costs are all
     * per-statement flush overhead, not per-row work: 50 single-row UPDATEs measured 1.0ms
     * each on this database, while the same 50 rows in one statement cost ~8ms in total.
     * Moving from three round trips per row to three per batch is therefore worth an order
     * of magnitude, and it is the only reason the drain rate can approach the grant rate.
     *
     * <h3>What is still decided per row</h3>
     * <ul>
     *   <li>The claim is still one conditional UPDATE whose WHERE restates the SELECT's
     *       predicates. Batching the ids does not weaken it, it amortises the flush: a row
     *       another instance already claimed simply yields a smaller rowcount.</li>
     *   <li>{@code attempts} is still incremented at claim time, so a sender that dies on
     *       every attempt still burns the budget, and {@code attempts<?} still caps it.</li>
     *   <li>The SENT stamp still carries {@code lease_epoch} <em>per row</em>, so a
     *       superseded attempt cannot write (see the class comment).</li>
     *   <li>Failures still go through {@link #recordFailure} one row at a time, because each
     *       needs its own backoff.</li>
     * </ul>
     *
     * <h3>The one semantic change: the confirm budget is per batch</h3>
     * Sends are issued back to back and then awaited, instead of awaited one at a time, so a
     * batch shares one {@code confirm-timeout-ms} budget rather than getting one per message.
     * If the first confirm stalls, the rest of that batch fails and is retried instead of
     * being waited on forever. The failure direction is a duplicate, never a loss - which is
     * the only direction this class is allowed to fail in.
     */
    private Tally dispatchBatch(Tally tally) {
        long scanStart = System.nanoTime();
        List<Map<String, Object>> due = db.queryForList(
                "SELECT id,event_id,payload,aggregate_id FROM token_outbox " +
                        "WHERE state='PENDING' AND next_attempt_at<=NOW() " +
                        "AND attempts<? " +
                        "AND (lease_until IS NULL OR lease_until<NOW()) " +
                        "ORDER BY id LIMIT ?",
                maxAttempts, batchSize);
        tally.scanNanos += System.nanoTime() - scanStart;
        tally.selected = due.size();
        if (due.isEmpty()) {
            return tally;
        }

        // select -> claim -> read back what we actually won. The read-back is what turns
        // "rowcount 47 of 50" into "these 47 rows, with these epochs"; it is one statement
        // and the only place the epoch of THIS attempt becomes known.
        long claimStart = System.nanoTime();
        Map<Long, Row> rows = new LinkedHashMap<>(due.size() * 2);
        for (Map<String, Object> row : due) {
            long id = longOf(row.get("id"));
            rows.put(id, new Row(id, String.valueOf(row.get("event_id")),
                    String.valueOf(row.get("payload")), longOf(row.get("aggregate_id"))));
        }
        claim(new ArrayList<>(rows.keySet()));
        List<Object> claimArgs = new ArrayList<>();
        claimArgs.add(instanceId);
        claimArgs.addAll(rows.keySet());
        for (Map<String, Object> won : db.queryForList(
                "SELECT id,lease_epoch,attempts FROM token_outbox " +
                        "WHERE state='SENDING' AND lease_owner=? " +
                        "AND id IN (" + placeholders(rows.size()) + ")",
                claimArgs.toArray())) {
            Row row = rows.get(longOf(won.get("id")));
            if (row != null) {
                row.epoch = longOf(won.get("lease_epoch"));
                row.attempt = (int) longOf(won.get("attempts"));
            }
        }
        tally.claimNanos += System.nanoTime() - claimStart;

        // Issue every send first, then await: 50 serialised confirms cost 50 round trips,
        // 50 pipelined sends cost one. Per-channel ordering is preserved either way.
        long publishStart = System.nanoTime();
        Map<Long, CorrelationData> inFlight = new LinkedHashMap<>();
        for (Row row : rows.values()) {
            if (row.epoch == 0) {
                continue;   // another instance won this row; not ours to publish
            }
            try {
                inFlight.put(row.id, send(row.eventId, row.orderId, row.payload));
            } catch (Exception e) {
                fail(row, e);
            }
        }
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(confirmTimeoutMs);
        List<Long> confirmed = new ArrayList<>(inFlight.size());
        for (Map.Entry<Long, CorrelationData> entry : inFlight.entrySet()) {
            Row row = rows.get(entry.getKey());
            try {
                awaitConfirm(entry.getValue(), deadline);
                confirmed.add(row.id);
            } catch (Exception e) {
                fail(row, e);
            }
        }
        tally.confirmNanos += System.nanoTime() - publishStart;

        long stampStart = System.nanoTime();
        stampSent(confirmed, rows);
        tally.published += confirmed.size();
        tally.stampNanos += System.nanoTime() - stampStart;
        return tally;
    }

    /** Claims the given ids in one statement, with the same predicates the SELECT used. */
    private void claim(List<Long> ids) {
        if (ids.isEmpty()) {
            return;
        }
        List<Object> args = new ArrayList<>();
        args.add(instanceId);
        args.add(leaseSeconds);
        args.add(maxAttempts);
        args.addAll(ids);
        db.update("UPDATE token_outbox SET state='SENDING', lease_owner=?, "
                        + "lease_until=TIMESTAMPADD(SECOND, ?, NOW()), "
                        + "lease_epoch=lease_epoch+1, attempts=attempts+1 "
                        + "WHERE state='PENDING' AND next_attempt_at<=NOW() AND attempts<? "
                        + "AND (lease_until IS NULL OR lease_until<NOW()) "
                        + "AND id IN (" + placeholders(ids.size()) + ")",
                args.toArray());
    }

    /**
     * Stamps SENT for the rows whose message was confirmed.
     *
     * <p>The epoch check is per row even though the statement is one: {@code (id=? AND
     * lease_epoch=?)} repeated. A row whose lease was recovered and re-claimed by someone
     * else - including by this same process - fails its pair and is left alone, which is
     * exactly what the fence is for.
     *
     * <p>When every row stamps, the fast path logs one line per event and returns. When the
     * count is short, one extra query decides, per row, whether this attempt wrote it.
     *
     * <h3>Why the per-row verdict reads lease_epoch and not state</h3>
     * The obvious check - "is the row still not SENT?" - is wrong in the one case that
     * matters. A superseded attempt can lose its fence <em>after</em> the winner has already
     * stamped the row SENT, so the row is SENT and the check concludes "mine". That is how a
     * batch-stamp rewrite first reported a fenced attempt as a success (H2 caught it): the
     * loser logged {@code OUTBOX_SENT attempt=1 epoch=1} for a row that the winner had
     * written at epoch 3. The only field that answers "did *I* write this" is the epoch, so
     * the verdict is {@code state=='SENT' && lease_epoch==myEpoch}.
     */
    private void stampSent(List<Long> ids, Map<Long, Row> rows) {
        if (ids.isEmpty()) {
            return;
        }
        StringBuilder filter = new StringBuilder();
        List<Object> args = new ArrayList<>();
        args.add(instanceId);
        for (Long id : ids) {
            if (filter.length() > 0) {
                filter.append(" OR ");
            }
            filter.append("(id=? AND lease_epoch=?)");
            args.add(id);
            args.add(rows.get(id).epoch);
        }
        int stamped = db.update("UPDATE token_outbox SET state='SENT', sent_at=NOW(), last_error=NULL, "
                        + "lease_owner=NULL, lease_until=NULL "
                        + "WHERE state='SENDING' AND lease_owner=? AND (" + filter + ")",
                args.toArray());
        if (stamped == ids.size()) {
            for (Long id : ids) {
                Row row = rows.get(id);
                log.info("OUTBOX_SENT event={} order={} attempt={} epoch={}",
                        row.eventId, row.orderId, row.attempt, row.epoch);
            }
            return;
        }

        Map<Long, Map<String, Object>> after = new LinkedHashMap<>();
        for (Map<String, Object> row : db.queryForList(
                "SELECT id,lease_epoch,state FROM token_outbox WHERE id IN ("
                        + placeholders(ids.size()) + ")",
                ids.toArray())) {
            after.put(longOf(row.get("id")), row);
        }
        for (Long id : ids) {
            Row row = rows.get(id);
            Map<String, Object> now = after.get(id);
            boolean survived = now != null
                    && "SENT".equals(String.valueOf(now.get("state")))
                    && longOf(now.get("lease_epoch")) == row.epoch;
            if (survived) {
                log.info("OUTBOX_SENT event={} order={} attempt={} epoch={}",
                        row.eventId, row.orderId, row.attempt, row.epoch);
            } else {
                // The fence fired: another attempt owns the row now, because our lease
                // expired and was recovered (or an operator re-drove it). The message is
                // out there - the duplicate that follows is expected and absorbed by the
                // consumer. This log is the only trace of the superseded attempt.
                log.warn("OUTBOX_SENT_STAMP_LOST event={} order={} owner={} epoch={} "
                                + "currentState={} currentEpoch={}",
                        row.eventId, row.orderId, instanceId, row.epoch,
                        now == null ? "GONE" : now.get("state"),
                        now == null ? -1 : longOf(now.get("lease_epoch")));
            }
        }
    }

    private void fail(Row row, Exception e) {
        recordFailure(row.id, row.eventId, row.orderId, row.attempt, row.epoch, e);
    }

    /**
     * Builds {@code ?,?,?} - the parameter list is built in the same order, so the two must
     * stay in step. Extracted because three statements need it.
     */
    private static String placeholders(int count) {
        StringBuilder sql = new StringBuilder(count * 2);
        for (int i = 0; i < count; i++) {
            if (i > 0) {
                sql.append(',');
            }
            sql.append('?');
        }
        return sql.toString();
    }

    /** One selected row, plus the claim this instance won on it ({@code epoch==0} = lost). */
    private static final class Row {
        final long id;
        final String eventId;
        final String payload;
        final long orderId;
        long epoch;
        int attempt;

        Row(long id, String eventId, String payload, long orderId) {
            this.id = id;
            this.eventId = eventId;
            this.payload = payload;
            this.orderId = orderId;
        }
    }

    /**
     * Publishes one message without waiting for its fate.
     *
     * <p>The raw JSON string stored in the outbox is sent as the body, byte for byte.
     * It is not re-serialised from a POJO: the wire message should be exactly the row
     * that was durably recorded, so that "what the consumer received" and "what the
     * outbox says was sent" cannot differ. That also makes a captured message and a
     * database row directly comparable during an incident.
     */
    private CorrelationData send(String eventId, long orderId, String payload) {
        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setContentEncoding("UTF-8");
        props.setMessageId(eventId);
        // Persistent + durable queue + durable exchange is what makes the message survive
        // a broker restart. Without this flag the message lives only in memory and a
        // restart silently drops everything queued - the exact loss the outbox exists to
        // prevent.
        props.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
        props.setHeader("orderId", orderId);
        props.setHeader(HEADER_RETRY, 0);

        Message message = new Message(payload.getBytes(StandardCharsets.UTF_8), props);
        CorrelationData correlation = new CorrelationData(eventId);
        rabbit.send(EXCHANGE_EVENTS, RK_GRANT, message, correlation);
        return correlation;
    }

    /**
     * Waits for one message's confirm and applies the two-part success test.
     *
     * <p>Delivered as ack <em>and</em> not returned. The broker confirms a message it could
     * not route, so confirm alone reports success for a message that was thrown away; that
     * is the failure this check exists for, not a theoretical one.
     *
     * <p>The broker emits {@code basic.return} BEFORE the ack for the same message, on the
     * same delivery thread, so by the time the confirm future completes a return (if any)
     * has already been recorded. Polling with a sleep here would add latency to every
     * healthy message to cover a window that does not exist.
     *
     * @param deadlineNanos absolute deadline shared by the whole batch (see
     *                      {@link #dispatchBatch})
     */
    private void awaitConfirm(CorrelationData correlation, long deadlineNanos) throws Exception {
        long remaining = deadlineNanos - System.nanoTime();
        if (remaining <= 0) {
            throw new IllegalStateException("CONFIRM_TIMEOUT: batch budget of "
                    + confirmTimeoutMs + "ms consumed by earlier messages");
        }
        CorrelationData.Confirm confirm = correlation.getFuture().get(remaining, TimeUnit.NANOSECONDS);
        if (confirm == null) {
            throw new IllegalStateException("CONFIRM_MISSING: broker produced no confirm within "
                    + confirmTimeoutMs + "ms");
        }
        if (!confirm.isAck()) {
            throw new IllegalStateException("CONFIRM_NACK: " + confirm.getReason());
        }
        Message returned = correlation.getReturnedMessage();
        if (returned != null) {
            throw new IllegalStateException("UNROUTABLE: exchange=" + EXCHANGE_EVENTS + " rk=" + RK_GRANT
                    + " reply=" + returned.getMessageProperties().getReceivedRoutingKey());
        }
    }

    private void recordFailure(long id, String eventId, long orderId, int attemptNow, long epoch, Exception e) {
        String error = (e.getClass().getSimpleName() + ": " + String.valueOf(e.getMessage()));
        if (error.length() > 500) {
            error = error.substring(0, 500);
        }
        try {
            if (attemptNow >= maxAttempts) {
                int archived = db.update(
                        "UPDATE token_outbox SET state='FAILED', last_error=?, " +
                                "lease_owner=NULL, lease_until=NULL " +
                                "WHERE id=? AND state='SENDING' AND lease_owner=? AND lease_epoch=?",
                        error, id, instanceId, epoch);
                log.error("OUTBOX_FAILED event={} order={} attempts={} archived={} error={}",
                        eventId, orderId, attemptNow, archived, error);
            } else {
                long delay = backoffSeconds(attemptNow);
                int requeued = db.update(
                        "UPDATE token_outbox SET state='PENDING', last_error=?, " +
                                "lease_owner=NULL, lease_until=NULL, " +
                                "next_attempt_at=TIMESTAMPADD(SECOND, ?, NOW()) " +
                                "WHERE id=? AND state='SENDING' AND lease_owner=? AND lease_epoch=?",
                        error, delay, id, instanceId, epoch);
                if (requeued == 1) {
                    log.warn("OUTBOX_RETRY event={} order={} attempt={}/{} in {}s error={}",
                            eventId, orderId, attemptNow, maxAttempts, delay, error);
                } else {
                    log.warn("OUTBOX_RETRY_SUPERSEDED event={} order={} attempt={}/{} epoch={} - " +
                            "another attempt owns this row, its schedule stands",
                            eventId, orderId, attemptNow, maxAttempts, epoch);
                }
            }
        } catch (Exception updateFailure) {
            // If even this fails the row stays SENDING with a lease; the sweep will pick
            // it up. Nothing is lost, only delayed.
            log.error("OUTBOX_FAILURE_RECORD_FAILED event={} error={}", eventId, updateFailure.toString());
        }
    }

    /**
     * Exponential backoff, capped.
     *
     * <p>Capped because the point of a cap is to keep a long outage from turning into a
     * reconnection storm when it ends: without it, a row that has been retrying for an
     * hour would wait another two hours after the broker comes back.
     *
     * <p>The shift is clamped to 20, which is a defensive bound rather than a correctness
     * fix. An earlier version of this comment claimed an unclamped shift would "wrap
     * negative"; that is wrong for a {@code long} - {@code 1L << 32} is 4294967296, not a
     * negative number. A negative intermediate needs a shift of 63 or more, which the
     * clamp prevents, and which {@code max-attempts} (10 by default) makes unreachable
     * anyway. The guard that actually matters is {@code attempt < 1}: Java masks the shift
     * count, so {@code 2L << -1} is {@code 2L << 63} = 0, i.e. "retry immediately", the
     * exact spin this method exists to avoid.
     */
    long backoffSeconds(int attempt) {
        if (attempt < 1) {
            attempt = 1;
        }
        int shift = Math.min(attempt - 1, 20);
        long delay = (long) initialBackoffSeconds << shift;
        return Math.min(delay, maxBackoffSeconds);
    }

    // ------------------------------------------------------------------ operator

    /**
     * Manual re-drive of an archived row.
     *
     * <p>Only {@code FAILED} is accepted. Re-driving a {@code SENT} row is technically
     * harmless (the consumer deduplicates) but it hides the fact that someone is
     * compensating for a delivery problem with a button that also masks the next one.
     * Failing the state check makes the operator look at the row first.
     *
     * <p>{@code attempts} is reset: the operator has presumably fixed the cause, and
     * leaving the counter at the cap would archive it again on the first new failure.
     */
    public int redrive(long id) {
        int updated = db.update(
                "UPDATE token_outbox SET state='PENDING', attempts=0, next_attempt_at=NOW(), " +
                        "lease_epoch=lease_epoch+1, " +
                        "last_error=CONCAT('REDRIVEN_BY_OPERATOR ', COALESCE(last_error,'')), " +
                        "lease_owner=NULL, lease_until=NULL " +
                        "WHERE id=? AND state='FAILED'", id);
        if (updated == 1) {
            log.warn("OUTBOX_REDRIVEN id={} operator=manual", id);
        }
        return updated;
    }

    private static long longOf(Object value) {
        return value == null ? 0L : ((Number) value).longValue();
    }

    private static final int MAX_LEASE_OWNER_LEN = 64;

    private static String buildInstanceId() {
        String host;
        try {
            host = java.net.InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            host = "unknown-host";
        }
        // RuntimeMXBean.getName() returns "<pid>@<host>"; keep only the pid so long
        // Kubernetes Pod names are not duplicated and never overflow lease_owner VARCHAR(64).
        String runtimeName = java.lang.management.ManagementFactory.getRuntimeMXBean().getName();
        int at = runtimeName.indexOf('@');
        String pid = at > 0 ? runtimeName.substring(0, at) : runtimeName;
        String suffix = "#" + pid + "#" + UUID.randomUUID().toString().substring(0, 8);
        int maxHostLen = Math.max(1, MAX_LEASE_OWNER_LEN - suffix.length());
        if (host.length() > maxHostLen) {
            host = host.substring(host.length() - maxHostLen);
        }
        return host + suffix;
    }
}
