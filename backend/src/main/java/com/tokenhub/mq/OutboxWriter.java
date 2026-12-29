package com.tokenhub.mq;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

import static com.tokenhub.mq.RabbitNames.AGGREGATE_ORDER;
import static com.tokenhub.mq.RabbitNames.EVENT_QUOTA_GRANT;

/**
 * Writes the outbox row. Always inside the caller's transaction.
 *
 * <p>{@link Propagation#MANDATORY} is not decoration: if this is ever called outside a
 * transaction, the whole guarantee collapses, because the row would commit on its own
 * while the order update it describes could still roll back. Failing loudly at the
 * call site is far better than a payment that is recorded as granted but whose order
 * stayed UNPAID. Spring throws {@code IllegalTransactionStateException} instead of
 * silently starting a new transaction.
 */
@Service
public class OutboxWriter {

    private final JdbcTemplate db;
    private final ObjectMapper mapper;

    public OutboxWriter(JdbcTemplate db, @Qualifier("outboxObjectMapper") ObjectMapper mapper) {
        this.db = db;
        this.mapper = mapper;
    }

    /**
     * Records "this order needs its quota delivered" as part of the payment transaction.
     *
     * @return the event id, i.e. the idempotency key the consumer will see
     * @throws IllegalStateException when the payload cannot be serialised - the caller's
     *         transaction must roll back rather than commit a payment whose event is
     *         unrepresentable
     */
    @Transactional(propagation = Propagation.MANDATORY, rollbackFor = Exception.class)
    public String appendQuotaGrantRequested(long orderId, long userId, long modelId,
                                            long tokenCount, long amountCents) {
        String eventId = UUID.randomUUID().toString();
        QuotaGrantEvent event = new QuotaGrantEvent(
                eventId, orderId, userId, modelId, tokenCount, amountCents,
                System.currentTimeMillis());

        String payload;
        try {
            payload = mapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            // A payment without an event is a lost grant; a payment that fails is a
            // retryable inconvenience. Roll back.
            throw new IllegalStateException("OUTBOX_PAYLOAD_UNSERIALISABLE order=" + orderId, e);
        }

        db.update(
                "INSERT INTO token_outbox(event_id,aggregate_type,aggregate_id,event_type,payload,state,attempts,next_attempt_at) " +
                        "VALUES(?,?,?,?,?,'PENDING',0,NOW())",
                eventId, AGGREGATE_ORDER, orderId, EVENT_QUOTA_GRANT, payload);

        return eventId;
    }
}
