package com.tokenhub.mq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

import static com.tokenhub.mq.RabbitNames.EXCHANGE_DLX;
import static com.tokenhub.mq.RabbitNames.EXCHANGE_EVENTS;
import static com.tokenhub.mq.RabbitNames.HEADER_RETRY;
import static com.tokenhub.mq.RabbitNames.QUEUE_GRANT;
import static com.tokenhub.mq.RabbitNames.QUEUE_GRANT_DLQ;
import static com.tokenhub.mq.RabbitNames.RK_GRANT_DLQ;
import static com.tokenhub.mq.RabbitNames.RK_GRANT_RETRY;

/**
 * Consumer for the quota grant queue.
 *
 * <h3>Acknowledgement timing, and why it is the only thing that matters here</h3>
 * The message is acknowledged <b>after</b> {@link QuotaGrantService#grant} has returned,
 * i.e. after its transaction committed. The three possible orderings are not equivalent:
 *
 * <ul>
 *   <li>Ack then commit, crash in between: the message is gone and the balance was never
 *       credited. Unrecoverable, silent.</li>
 *   <li>Commit then ack, crash in between: the message is redelivered and the grant is
 *       already applied. The duplicate is absorbed by the order-status CAS. Recoverable.</li>
 *   <li>Ack inside the transaction: the ack may be visible to the broker while the
 *       transaction is still rolling back. Same failure as the first case, plus a lie.</li>
 * </ul>
 *
 * This class does the second one, which is why {@code AcknowledgeMode.MANUAL} is set on
 * the container factory and why nothing here relies on Spring's auto-ack.
 *
 * <h3>Retry policy</h3>
 * Three outcomes, three destinations:
 * <table>
 *   <tr><th>Outcome</th><th>Destination</th><th>Why</th></tr>
 *   <tr><td>grant committed, or "already granted"</td><td>ack, done</td>
 *       <td>Both are success. A duplicate delivery is the expected price of at-least-once
 *           and must not be treated as an error.</td></tr>
 *   <tr><td>{@link UnrecoverableEventException}</td><td>DLQ</td>
 *       <td>The verdict will not change. Retrying burns time and hides the problem.</td></tr>
 *   <tr><td>anything else</td><td>retry queue, while attempts remain</td>
 *       <td>Transient by assumption: deadlock, lock wait timeout, connection reset.</td></tr>
 * </table>
 *
 * <p>The normal path never calls {@code basicNack(requeue=true)}. A requeued message
 * goes back to the head of the queue immediately, so a message that fails deterministically
 * spins at full CPU and starves the healthy messages behind it. The bound is structural:
 * a message either retries through a delay queue with a counter, or it is dead lettered.
 *
 * <p>The one exception is the failure of the failure handler itself: if publishing to the
 * retry queue <em>and</em> publishing to the DLQ both throw, the only remaining options are
 * "drop it" and "hand it back to the broker". Handing it back is chosen, because a broker
 * redelivery costs CPU while a dropped message costs a customer's balance. It is throttled
 * (see {@link #giveBack}) so that "costs CPU" stays a cost and does not become an outage.
 *
 * <h3>V0.7.1: the bug this class had</h3>
 * Up to V0.7 every failure path called {@code deadLetter(...)} and then acked
 * unconditionally. {@code deadLetter} logged its own publish failure and returned nothing,
 * so a DLQ republish that was NACKed or unroutable still ended with {@code basicAck} - the
 * message was destroyed on exactly the day the DLQ was needed. The comment above the code
 * said "give it back rather than lose it" while the code acked. Every path now branches on
 * the boolean result of the republish, and only acks when the replacement copy is confirmed.
 */
@Component
public class QuotaGrantListener {

    private static final Logger log = LoggerFactory.getLogger(QuotaGrantListener.class);

    private final QuotaGrantService grants;
    private final RabbitTemplate rabbit;
    private final ObjectMapper mapper;

    @Value("${tokenhub.outbox.consumer-max-attempts:3}")
    private int maxAttempts;

    @Value("${tokenhub.outbox.confirm-timeout-ms:5000}")
    private long confirmTimeoutMs;

    /**
     * Delay before handing a message back to the broker when no other destination accepted
     * it. Without it, a broker that is up while MySQL is down becomes a busy loop: the
     * consumer takes the message, fails instantly, nacks, and the broker hands it straight
     * back. The message is not lost either way; this only bounds the rate.
     */
    @Value("${tokenhub.outbox.nack-throttle-ms:2000}")
    private long nackThrottleMs;

    public QuotaGrantListener(QuotaGrantService grants,
                              RabbitTemplate outboxRabbitTemplate,
                              @Qualifier("outboxObjectMapper") ObjectMapper mapper) {
        this.grants = grants;
        this.rabbit = outboxRabbitTemplate;
        this.mapper = mapper;
    }

    @RabbitListener(queues = QUEUE_GRANT, containerFactory = "manualAckContainerFactory")
    public void onGrantRequest(Message message, Channel channel) throws IOException {
        long tag = message.getMessageProperties().getDeliveryTag();
        String eventId = message.getMessageProperties().getMessageId();
        int delivered = retryCount(message);

        QuotaGrantEvent event;
        try {
            event = mapper.readValue(message.getBody(), QuotaGrantEvent.class);
            if (event.getEventId() == null) {
                event.setEventId(eventId);
            }
        } catch (Exception parseFailure) {
            // A body that is not our JSON cannot be fixed by retrying. This is the one case
            // where there may be no order id to record, so the dead letter row is written
            // with what we have: the raw body and the parse error.
            log.error("GRANT_PAYLOAD_UNPARSEABLE event={} error={}", eventId, parseFailure.toString());
            if (deadLetter(message, eventId, null, 0, parseFailure)) {
                channel.basicAck(tag, false);
            } else {
                // Cannot even record it. Hand it back rather than delete the only copy.
                giveBack(channel, tag, eventId, "dead-letter publish failed");
            }
            return;
        }

        long orderId = event.getOrderId() == null ? -1L : event.getOrderId();
        int attempt = delivered + 1;

        try {
            long grantStart = System.nanoTime();
            QuotaGrantService.Outcome outcome = grants.grant(event);
            // The transaction has committed at this point. Only now is it safe to ack.
            //
            // Timed here rather than inside the service: the service method returns before
            // Spring commits, so an inner measurement would systematically understate the
            // cost by exactly the part that matters (the commit flush). This number is what
            // the V0.7.2 report calls "per-grant cost".
            long grantMs = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - grantStart);
            if (outcome == QuotaGrantService.Outcome.ALREADY_GRANTED) {
                log.info("GRANT_DUPLICATE_IGNORED event={} order={} ms={}", event.getEventId(), orderId, grantMs);
            } else {
                log.info("GRANT_TIMING event={} order={} ms={}", event.getEventId(), orderId, grantMs);
            }
            channel.basicAck(tag, false);
        } catch (UnrecoverableEventException unrecoverable) {
            log.error("GRANT_UNRECOVERABLE event={} order={} code={} message={}",
                    event.getEventId(), orderId, unrecoverable.getCode(), unrecoverable.getMessage());
            safeNoteAttempt(event, attempt, unrecoverable.getMessage());
            if (deadLetter(message, event.getEventId(), orderId, attempt, unrecoverable)) {
                channel.basicAck(tag, false);
            } else {
                giveBack(channel, tag, event.getEventId(), "dead-letter publish failed");
            }
        } catch (Exception transientFailure) {
            log.warn("GRANT_FAILED event={} order={} attempt={}/{} error={}",
                    event.getEventId(), orderId, attempt, maxAttempts, transientFailure.toString());
            safeNoteAttempt(event, attempt, transientFailure.toString());
            if (attempt >= maxAttempts) {
                if (deadLetter(message, event.getEventId(), orderId, attempt, transientFailure)) {
                    channel.basicAck(tag, false);
                } else {
                    giveBack(channel, tag, event.getEventId(), "dead-letter publish failed at cap");
                }
            } else if (scheduleRetry(message, attempt + 1)) {
                channel.basicAck(tag, false);
            } else if (deadLetter(message, event.getEventId(), orderId, attempt, transientFailure)) {
                // The retry copy could not be published, but the event is now durable as a
                // dead letter. Acking here is safe: a copy exists, in a place a human reads.
                log.warn("GRANT_RETRY_PUBLISH_FAILED_BUT_DEAD_LETTERED event={} order={}",
                        event.getEventId(), orderId);
                channel.basicAck(tag, false);
            } else {
                // Both destinations refused. Only now is "give it back" the right answer.
                giveBack(channel, tag, event.getEventId(), "retry and dead-letter publish both failed");
            }
        }
    }

    // ------------------------------------------------------------------ internals

    /**
     * Last resort when no publish could be confirmed: hand the message back to the broker.
     *
     * <p>Throttled on purpose. {@code basicNack(requeue=true)} puts the message back at the
     * head of the queue immediately, so on a persistent failure (MySQL down, broker up) this
     * path can run thousands of times per second, saturating the consumer, the broker's
     * management plane, and the log file. The sleep bounds it to one attempt per
     * {@code nack-throttle-ms}. The consumer is single-threaded per container
     * ({@code concurrentConsumers=1}), so the sleep costs throughput we could not have used
     * anyway - it does not compete with healthy messages, because there are none on this
     * channel while the dependency is down.
     */
    private void giveBack(Channel channel, long tag, String eventId, String reason) throws IOException {
        log.error("GRANT_REQUEUE_LAST_RESORT event={} reason={} throttleMs={}",
                eventId, reason, nackThrottleMs);
        try {
            Thread.sleep(nackThrottleMs);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        channel.basicNack(tag, false, true);
    }

    /**
     * Republishes a copy into the delay queue.
     *
     * <p>A copy, not the same message: the original still has to be acked on this channel,
     * and a message object cannot be republished with a modified header. The body is carried
     * over byte for byte so the retry is indistinguishable from the original apart from its
     * counter.
     *
     * <p>Returns false when the republish could not be confirmed - which is not the same as
     * "was not sent". The caller dead-letters in that case, accepting a possible duplicate
     * dead letter rather than a possibly lost grant.
     */
    private boolean scheduleRetry(Message original, int nextAttempt) {
        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setContentEncoding("UTF-8");
        props.setMessageId(original.getMessageProperties().getMessageId());
        props.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
        props.setHeader(HEADER_RETRY, nextAttempt);
        Object orderHeader = original.getMessageProperties().getHeader("orderId");
        if (orderHeader != null) {
            props.setHeader("orderId", orderHeader);
        }

        Message copy = new Message(original.getBody(), props);
        return publishConfirmed(EXCHANGE_EVENTS, RK_GRANT_RETRY, copy);
    }

    /**
     * Moves a message to the dead letter exchange with its reason attached.
     *
     * <p>The reason rides in headers rather than being copied into {@code token_dead_letter}
     * directly, so that the only writer of that table is the DLQ listener. One writer means
     * one code path to reason about when the queue is drained by an operator mid-flight.
     *
     * @return true only when the broker confirmed the republish AND routed it. The caller
     *         must not ack the original on false: an unconfirmed dead letter means the event
     *         exists nowhere, and acking would delete the only copy.
     */
    private boolean deadLetter(Message original, String eventId, Long orderId, int attempts, Exception error) {
        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setContentEncoding("UTF-8");
        props.setMessageId(eventId);
        props.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
        props.setHeader(HEADER_RETRY, attempts);
        if (orderId != null) {
            props.setHeader("orderId", orderId);
        }
        props.setHeader("x-tokenhub-error-type", error.getClass().getSimpleName());
        String text = String.valueOf(error.getMessage());
        props.setHeader("x-tokenhub-error", text.length() > 400 ? text.substring(0, 400) : text);

        Message copy = new Message(original.getBody(), props);
        if (!publishConfirmed(EXCHANGE_DLX, RK_GRANT_DLQ, copy)) {
            log.error("GRANT_DEAD_LETTER_FAILED event={} order={} - message NOT recorded", eventId, orderId);
            return false;
        }
        return true;
    }

    private boolean publishConfirmed(String exchange, String routingKey, Message message) {
        try {
            CorrelationData correlation = new CorrelationData(
                    String.valueOf(message.getMessageProperties().getMessageId()));
            rabbit.send(exchange, routingKey, message, correlation);
            CorrelationData.Confirm confirm = correlation.getFuture().get(confirmTimeoutMs, TimeUnit.MILLISECONDS);
            if (confirm == null || !confirm.isAck()) {
                log.error("REPUBLISH_NACK exchange={} rk={} reason={}", exchange, routingKey,
                        confirm == null ? "no confirm" : confirm.getReason());
                return false;
            }
            Message returned = correlation.getReturnedMessage();
            if (returned != null) {
                log.error("REPUBLISH_UNROUTABLE exchange={} rk={}", exchange, routingKey);
                return false;
            }
            return true;
        } catch (Exception e) {
            log.error("REPUBLISH_FAILED exchange={} rk={} error={}", exchange, routingKey, e.toString());
            return false;
        }
    }

    /**
     * Best-effort attempt bookkeeping. Never allowed to break the delivery: the caller is
     * already in an error path, and losing the note is far cheaper than losing the message.
     */
    private void safeNoteAttempt(QuotaGrantEvent event, int attempt, String error) {
        try {
            grants.noteAttempt(event, attempt, error);
        } catch (Exception e) {
            log.warn("GRANT_ATTEMPT_NOTE_FAILED event={} order={} error={}",
                    event.getEventId(), event.getOrderId(), e.toString());
        }
    }

    /**
     * Our own counter, carried in a header.
     *
     * <p>Deliberately not {@code x-death}: that header is written by the broker and counts
     * dead-letter hops (one per TTL expiry), which is not the same number as "how many times
     * did the business logic fail". Using it would make the retry budget depend on topology
     * changes.
     */
    private static int retryCount(Message message) {
        Object raw = message.getMessageProperties().getHeader(HEADER_RETRY);
        if (raw == null) {
            return 0;
        }
        if (raw instanceof Number) {
            return ((Number) raw).intValue();
        }
        try {
            return Integer.parseInt(String.valueOf(raw));
        } catch (NumberFormatException e) {
            return 0;
        }
    }
}
