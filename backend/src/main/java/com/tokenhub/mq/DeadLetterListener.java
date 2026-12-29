package com.tokenhub.mq;

import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import static com.tokenhub.mq.RabbitNames.HEADER_RETRY;
import static com.tokenhub.mq.RabbitNames.QUEUE_GRANT_DLQ;

/**
 * Drains the dead letter queue into {@code token_dead_letter}.
 *
 * <h3>Why materialise the DLQ at all</h3>
 * The messages could simply sit in RabbitMQ and be inspected through the management API.
 * That works until the moment it is needed most: an incident where the broker is the thing
 * that is unwell. It also cannot answer "show me every failure for order 12345 since
 * Tuesday" without an HTTP call per message.
 *
 * <p>So the queue is kept as the transport and the table as the record. The queue holds
 * what has not been drained yet (normally nothing); the table holds the history, is
 * queryable with SQL, survives broker rebuilds, and is what the operator console reads.
 *
 * <p>Draining means the message leaves the queue, so a lost {@code token_grant} is no
 * longer visible in the broker. It is not lost: the row records the payload verbatim and
 * {@code state='NEW'}, and the admin API can replay it.
 *
 * <h3>What V0.7.1 changed</h3>
 * Two things, both found by audit rather than by an incident:
 *
 * <ol>
 *   <li><b>Hot loop.</b> The failure path nacked with {@code requeue=true} immediately. With
 *       MySQL down and the broker up, that is an unbounded loop: take, fail, nack, take.
 *       It burns a core, floods the log, and - because the container has one consumer -
 *       starves every other message in the DLQ. The nack is now preceded by a throttling
 *       sleep. The message is still never dropped; only the rate is bounded.</li>
 *   <li><b>Duplicate rows.</b> The table had no uniqueness at all, so any redelivery of an
 *       already-recorded dead letter (the ack-after-insert crash window) produced a second
 *       row, and an operator replaying "one" of them was looking at the wrong evidence.
 *       {@code dedupe_key} (see the v07.1 migration) makes "at most one OPEN row per event"
 *       a database constraint instead of a hope, while still allowing a fresh row after a
 *       replay fails again.</li>
 * </ol>
 */
@Component
public class DeadLetterListener {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterListener.class);

    private final JdbcTemplate db;

    /** Consecutive failed drains; used only to keep the log readable during an outage. */
    private final java.util.concurrent.atomic.AtomicLong failureStreak =
            new java.util.concurrent.atomic.AtomicLong();

    @Value("${tokenhub.outbox.nack-throttle-ms:2000}")
    private long nackThrottleMs;

    public DeadLetterListener(JdbcTemplate db) {
        this.db = db;
    }

    @RabbitListener(queues = QUEUE_GRANT_DLQ, containerFactory = "manualAckContainerFactory")
    public void onDeadLetter(Message message, Channel channel) throws IOException {
        long tag = message.getMessageProperties().getDeliveryTag();
        String eventId = message.getMessageProperties().getMessageId();
        String body = new String(message.getBody(), StandardCharsets.UTF_8);

        // A message that did not come from our outbox has no message id: a hand-publish, a
        // message moved by a tool, or another producer sharing the DLX. token_dead_letter.event_id
        // is NOT NULL and the dedupe key is derived from it, so a null id does not merely look
        // untidy - the INSERT fails every single time, the listener nacks, throttles, retries,
        // and never makes progress. Because this consumer is single-threaded, one such message
        // blocks every other dead letter behind it for as long as it exists.
        //
        // Deriving the id from the body keeps "same body recorded once" (which is what the
        // unique key is for) while giving the row a stable name an operator can search for.
        if (eventId == null || eventId.trim().isEmpty()) {
            eventId = "NO-MSGID-" + sha256(body).substring(0, 16);
            log.warn("DEAD_LETTER_WITHOUT_MESSAGE_ID derived={} - message carried no " +
                    "message_id, recording it under a content hash", eventId);
        }
        Object orderHeader = message.getMessageProperties().getHeader("orderId");
        Long orderId = null;
        if (orderHeader instanceof Number) {
            long value = ((Number) orderHeader).longValue();
            orderId = value > 0 ? value : null;
        }

        String errorType = stringHeader(message, "x-tokenhub-error-type");
        String errorMessage = stringHeader(message, "x-tokenhub-error");
        int attempts = intHeader(message, HEADER_RETRY);

        try {
            // Portable equivalent of "insert unless an open row for this event exists".
            // ON DUPLICATE KEY UPDATE rather than INSERT IGNORE: a second delivery for the
            // same event usually carries a HIGHER attempt count (the retry counter rides in
            // a header), and GREATEST keeps the most informative value on the surviving row.
            int written = db.update(
                    "INSERT INTO token_dead_letter(event_id,order_id,payload,error_type,error_message,attempts,state) " +
                            "VALUES(?,?,?,?,?,?,'NEW') " +
                            "ON DUPLICATE KEY UPDATE attempts=GREATEST(attempts,VALUES(attempts)), " +
                            "error_type=COALESCE(VALUES(error_type),error_type), " +
                            "error_message=COALESCE(VALUES(error_message),error_message)",
                    eventId, orderId, body, errorType, truncate(errorMessage, 500), attempts);
            channel.basicAck(tag, false);
            failureStreak.set(0);
            if (written == 1) {
                log.error("DEAD_LETTER_RECORDED event={} order={} attempts={} error={}",
                        eventId, orderId, attempts, errorMessage);
            } else {
                log.warn("DEAD_LETTER_DUPLICATE_IGNORED event={} order={} attempts={} - an open row " +
                        "for this event already exists", eventId, orderId, attempts);
            }
        } catch (Exception e) {
            // The database is unavailable. Requeue rather than ack: acking would discard the
            // only copy of a failed grant event during exactly the outage when it is most
            // needed. The sleep is what keeps this from becoming a busy loop, and the log is
            // sampled so that a ten-minute outage produces a readable file.
            long streak = failureStreak.incrementAndGet();
            if (streak == 1 || streak % 30 == 0) {
                log.error("DEAD_LETTER_RECORD_FAILED event={} order={} streak={} throttleMs={} error={}",
                        eventId, orderId, streak, nackThrottleMs, e.toString());
            }
            try {
                Thread.sleep(nackThrottleMs);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            channel.basicNack(tag, false, true);
        }
    }

    private static String stringHeader(Message message, String name) {
        Object value = message.getMessageProperties().getHeader(name);
        return value == null ? null : String.valueOf(value);
    }

    private static int intHeader(Message message, String name) {
        Object value = message.getMessageProperties().getHeader(name);
        if (value instanceof Number) {
            return ((Number) value).intValue();
        }
        try {
            return value == null ? 0 : Integer.parseInt(String.valueOf(value));
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    private static String truncate(String value, int max) {
        if (value == null || value.length() <= max) {
            return value;
        }
        return value.substring(0, max);
    }

    /**
     * Stable hex digest of a message body, used to name a message that arrived without one.
     *
     * <p>Hashing the body rather than generating a random id is what makes duplicates of the
     * same anonymous body collapse onto one row, which is the same guarantee the dedupe key
     * gives to properly identified events.
     */
    private static String sha256(String body) {
        try {
            byte[] digest = java.security.MessageDigest.getInstance("SHA-256")
                    .digest(body.getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder(digest.length * 2);
            for (byte b : digest) {
                hex.append(Character.forDigit((b >> 4) & 0xF, 16));
                hex.append(Character.forDigit(b & 0xF, 16));
            }
            return hex.toString();
        } catch (java.security.NoSuchAlgorithmException impossible) {
            // SHA-256 is required of every Java platform; if it is absent, an id is still
            // needed or the row cannot be written at all.
            return Long.toHexString(body.hashCode() * 31L + body.length());
        }
    }
}
