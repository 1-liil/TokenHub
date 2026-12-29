package com.tokenhub.mq;

import com.tokenhub.dto.Result;
import com.tokenhub.utils.AdminInterceptor;
import com.tokenhub.utils.UserHolder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.tokenhub.mq.RabbitNames.EXCHANGE_EVENTS;
import static com.tokenhub.mq.RabbitNames.HEADER_RETRY;
import static com.tokenhub.mq.RabbitNames.RK_GRANT;

/**
 * Operator console for the asynchronous settlement path.
 *
 * <p>Everything lives under {@code /admin}, which is already gated by
 * {@code AdminInterceptor.forApi()} in {@link com.tokenhub.config.MvcConfig}. The redundant
 * check inside each handler is intentional: the route-level interceptor protects the URL,
 * the method-level check protects the method, and a future refactor that changes the
 * interceptor's path patterns then fails closed instead of exposing balances to any logged
 * in user.
 *
 * <h3>Deliberate limits</h3>
 * Nothing here mutates business data. The two POSTs move a message between queues
 * ({@code redrive}, {@code replay}) and are the only way a message re-enters the pipeline;
 * there is no endpoint that edits a balance. An operator who can edit a balance is an
 * operator who will eventually edit the wrong one, and the ledger would no longer prove
 * anything.
 */
@RestController
public class OutboxAdminController {

    private static final Logger log = LoggerFactory.getLogger(OutboxAdminController.class);

    private final AdminInterceptor admins;
    private final OutboxAdminService queries;
    private final OutboxDispatcher dispatcher;
    private final SettlementDrainService drains;
    private final RabbitTemplate rabbit;

    @Value("${tokenhub.outbox.stuck-after-seconds:120}")
    private long stuckAfterSeconds;

    @Value("${tokenhub.outbox.confirm-timeout-ms:5000}")
    private long confirmTimeoutMs;

    public OutboxAdminController(AdminInterceptor admins, OutboxAdminService queries,
                                 OutboxDispatcher dispatcher, SettlementDrainService drains,
                                 RabbitTemplate outboxRabbitTemplate) {
        this.admins = admins;
        this.queries = queries;
        this.dispatcher = dispatcher;
        this.drains = drains;
        this.rabbit = outboxRabbitTemplate;
    }

    // ------------------------------------------------------------------ outbox

    @GetMapping("/admin/outbox/summary")
    public ResponseEntity<Result> summary() {
        requireAdmin();
        Map<String, Object> data = queries.outboxSummary();
        data.put("instance", dispatcher.getInstanceId());
        return ResponseEntity.ok(Result.ok(data));
    }

    @GetMapping("/admin/outbox")
    public ResponseEntity<Result> list(@RequestParam(required = false) String state,
                                       @RequestParam(defaultValue = "50") int limit) {
        requireAdmin();
        return ResponseEntity.ok(Result.ok(queries.outboxRows(state, limit)));
    }

    /**
     * Puts an archived message back into the pending pool.
     *
     * <p>Returns 409 rather than 200 with a zero when the row is not in FAILED. The
     * difference matters: "I did nothing because the state was wrong" and "I re-queued it"
     * must not look the same in an incident log.
     */
    @PostMapping("/admin/outbox/{id}/redrive")
    public ResponseEntity<Result> redrive(@PathVariable long id) {
        requireAdmin();
        int updated = dispatcher.redrive(id);
        if (updated != 1) {
            return ResponseEntity.status(409)
                    .body(Result.fail("只有 FAILED 状态的消息可以重投"));
        }
        return ResponseEntity.ok(Result.ok("redriven"));
    }

    // ------------------------------------------------------------------ settlement

    @GetMapping("/admin/settlement/pending")
    public ResponseEntity<Result> pending() {
        requireAdmin();
        return ResponseEntity.ok(Result.ok(queries.pendingGrants(stuckAfterSeconds)));
    }

    @GetMapping("/admin/settlement/consistency")
    public ResponseEntity<Result> consistency() {
        requireAdmin();
        return ResponseEntity.ok(Result.ok(queries.consistency(stuckAfterSeconds)));
    }

    /**
     * Synchronously grants every order that is still {@code PAID}.
     *
     * <p>This is the only supported way to clear a backlog before downgrading, and the only
     * supported answer to "the dispatcher has been broken for an hour, how do I get these
     * customers their quota now". It calls the same service method the consumer uses, so it
     * cannot produce rows the consumer would not have produced.
     *
     * <p>Deliberately not exposed as a scheduled job: a drain is always a human decision
     * about a degraded system, and automating it would hide the degradation.
     */
    @PostMapping("/admin/settlement/drain")
    public ResponseEntity<Result> drain(@RequestParam(defaultValue = "200") int limit,
                                        @RequestParam(defaultValue = "5") long ageSeconds) {
        requireAdmin();
        Map<String, Object> result = drains.drain(limit, ageSeconds);
        result.put("remainingPaid", drains.remaining());
        return ResponseEntity.ok(Result.ok(result));
    }

    // ------------------------------------------------------------------ dead letters

    @GetMapping("/admin/deadletter")
    public ResponseEntity<Result> deadLetters(@RequestParam(required = false) String state,
                                              @RequestParam(defaultValue = "50") int limit) {
        requireAdmin();
        return ResponseEntity.ok(Result.ok(queries.deadLetters(state, limit)));
    }

    @GetMapping("/admin/deadletter/{id}")
    public ResponseEntity<Result> deadLetter(@PathVariable long id) {
        requireAdmin();
        Map<String, Object> row = queries.deadLetter(id);
        if (row == null) {
            return ResponseEntity.status(404).body(Result.fail("死信不存在"));
        }
        return ResponseEntity.ok(Result.ok(row));
    }

    /**
     * Replays a dead lettered event into the work exchange.
     *
     * <p>Safe to do more than once: the stored payload keeps its original {@code eventId},
     * and the consumer's order-status CAS makes the second application a no-op. That is the
     * whole reason the payload is stored verbatim instead of a summary of it.
     *
     * <h3>Two kinds of idempotence, defended in two different places</h3>
     * <b>Business idempotence</b> - the same event applied N times credits once - is the
     * consumer's job ({@code token_order} CAS + {@code uq_grant}) and it is why replaying is
     * safe at all. <b>Operator idempotence</b> - one click publishes once - cannot be the
     * consumer's job, because a replay and a broker redelivery look identical to it. So it is
     * defended here, <em>before</em> the publish, by taking a durable claim on the row
     * ({@code NEW -> REPLAYING}, see {@code claimReplay}).
     *
     * <p>V0.7.1 got this backwards: it published first and made only the final state write
     * conditional, so two concurrent clicks both put a message on the wire and one of them was
     * told 409 afterwards. Business state stayed correct, which is exactly what made it easy to
     * miss - the audit trail was right about the outcome and wrong about the action.
     *
     * <h3>The price of claiming first, and why it is paid explicitly</h3>
     * A process that dies between claim and publish leaves the row in REPLAYING with an
     * unknown outcome. It is not auto-recovered: re-publishing could duplicate a message that
     * is already out, which is the duplicate this change removed. The row is visible through
     * reconciliation ({@code staleReplays}) and is cleared only by {@link #reclaimStale}, after
     * a human has checked whether the grant landed.
     *
     * <p>A publish that fails cleanly (no confirm, nack, or returned message) provably put
     * nothing on the wire, so the claim is given back immediately and the row returns to NEW
     * with the reason recorded.
     */
    @PostMapping("/admin/deadletter/{id}/replay")
    public ResponseEntity<Result> replay(@PathVariable long id) {
        requireAdmin();
        Map<String, Object> row = queries.deadLetter(id);
        if (row == null) {
            return ResponseEntity.status(404).body(Result.fail("死信不存在"));
        }
        String state = String.valueOf(row.get("state"));
        if ("REPLAYED".equals(state)) {
            return ResponseEntity.status(409).body(Result.fail("该死信已重投过"));
        }
        if ("REPLAYING".equals(state)) {
            // Still claimed by somebody (or by a process that died). Either way the operator
            // must look at the claim, not publish a second copy behind it.
            return ResponseEntity.status(409).body(Result.fail(
                    "该死信正在重投中（claim by " + row.get("replay_owner")
                            + " at " + row.get("replay_claimed_at")
                            + "）；若确认该进程已退出，先调用 reclaim"));
        }

        String payload = String.valueOf(row.get("payload"));
        String eventId = String.valueOf(row.get("event_id"));
        Object orderId = row.get("order_id");

        // The claim is the gate. Whoever wins it publishes once; the loser never reaches
        // rabbit.send, which is the whole difference from V0.7.1.
        String owner = replayOwner();
        if (!queries.claimReplay(id, owner)) {
            return ResponseEntity.status(409).body(Result.fail("并发重投：另一请求已认领该死信"));
        }

        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setContentEncoding("UTF-8");
        props.setMessageId(eventId);
        props.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
        // Retry counter is reset: the operator is asserting the cause is fixed, and a
        // counter left at the cap would archive the message on its first new failure.
        props.setHeader(HEADER_RETRY, 0);
        if (orderId != null) {
            props.setHeader("orderId", orderId);
        }

        Message message = new Message(payload.getBytes(StandardCharsets.UTF_8), props);
        CorrelationData correlation = new CorrelationData(eventId);
        String failure;
        try {
            rabbit.send(EXCHANGE_EVENTS, RK_GRANT, message, correlation);
            CorrelationData.Confirm confirm = correlation.getFuture().get(confirmTimeoutMs, TimeUnit.MILLISECONDS);
            if (confirm == null) {
                failure = "no confirm within " + confirmTimeoutMs + "ms";
            } else if (!confirm.isAck()) {
                failure = "broker nack: " + confirm.getReason();
            } else if (correlation.getReturnedMessage() != null) {
                failure = "unroutable: exchange " + EXCHANGE_EVENTS + " has no binding for " + RK_GRANT;
            } else {
                failure = null;
            }
        } catch (Exception e) {
            failure = e.getClass().getSimpleName() + ": " + e.getMessage();
        }

        if (failure != null) {
            // Nothing reached the broker, so the claim must go back - otherwise a broker
            // outage would silently convert every dead letter into a REPLAYING row that only
            // a human can clear. Recording the reason on the row is what makes the next
            // operator see why it is still NEW.
            queries.abortReplay(id, owner, failure);
            log.error("DEAD_LETTER_REPLAY_FAILED id={} event={} owner={} reason={}", id, eventId, owner, failure);
            return ResponseEntity.status(502).body(Result.fail("重投未被 broker 确认: " + failure));
        }

        if (!queries.finishReplay(id, owner)) {
            // The claim was reclaimed underneath us (stale recovery). The message is already
            // on the wire, so this is a signal to look, not a rollback: the row is NEW again
            // and a second replay would duplicate it.
            log.error("DEAD_LETTER_REPLAY_CLAIM_LOST id={} event={} owner={} - message was published, "
                    + "check token_grant for the order before replaying again", id, eventId, owner);
            return ResponseEntity.status(409).body(Result.fail(
                    "消息已发出，但认领已被回收：请先核对 token_grant 再决定是否再次重投"));
        }
        log.warn("DEAD_LETTER_REPLAYED id={} event={} order={} owner={}", id, eventId, orderId, owner);
        return ResponseEntity.ok(Result.ok("replayed"));
    }

    /**
     * Clears a stale REPLAYING claim so the dead letter can be replayed again.
     *
     * <p>The only exit from the crash window described in {@link #replay}. It publishes
     * nothing and takes no decision on the operator's behalf: it records that an attempt with
     * unknown outcome has been judged safe to retry. Whoever calls it is expected to have
     * checked whether the grant for that order already landed.
     */
    @PostMapping("/admin/deadletter/{id}/reclaim")
    public ResponseEntity<Result> reclaimStale(@PathVariable long id) {
        requireAdmin();
        Map<String, Object> row = queries.deadLetter(id);
        if (row == null) {
            return ResponseEntity.status(404).body(Result.fail("死信不存在"));
        }
        if (!"REPLAYING".equals(String.valueOf(row.get("state")))) {
            return ResponseEntity.status(409).body(Result.fail(
                    "只有滞留在 REPLAYING 的死信可以回收，当前 state=" + row.get("state")));
        }
        if (!queries.reclaimStale(id)) {
            return ResponseEntity.status(409).body(Result.fail("回收失败：状态已变化，请重新查看"));
        }
        log.warn("DEAD_LETTER_CLAIM_RECLAIMED id={} event={} previousOwner={}",
                id, row.get("event_id"), row.get("replay_owner"));
        return ResponseEntity.ok(Result.ok("reclaimed"));
    }

    // ------------------------------------------------------------------ plumbing

    /**
     * Identity written into the claim. Not an authorisation check - {@link #requireAdmin} owns
     * that - but an alibi: when a row is stuck in REPLAYING, this is how an operator finds out
     * which process was mid-replay.
     */
    private String replayOwner() {
        Long adminId = UserHolder.getUser() == null ? null : UserHolder.getUser().getId();
        return "admin:" + adminId + "@" + dispatcher.getInstanceId();
    }

    private void requireAdmin() {
        if (UserHolder.getUser() == null || !admins.isAdmin(UserHolder.getUser().getId())) {
            throw new ResponseStatusException(org.springframework.http.HttpStatus.FORBIDDEN, "需要管理员权限");
        }
    }

    @ExceptionHandler(ResponseStatusException.class)
    public ResponseEntity<Result> handle(ResponseStatusException e) {
        return ResponseEntity.status(e.getStatus()).body(Result.fail(e.getReason()));
    }
}
