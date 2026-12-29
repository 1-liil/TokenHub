package com.tokenhub.mq;

/**
 * Payload of the "quota grant requested" event.
 *
 * <p>Field choice is deliberate: the payload carries the numbers that were true at
 * payment time, not a pointer to a row the consumer would re-read. A consumer that
 * re-read {@code token_order} would grant whatever the order says <em>now</em>, so a
 * later mutation of the order (or a re-used order id in a restored backup) would
 * silently change what a historical event means.
 *
 * <p>{@code eventId} is repeated in the body even though it also travels in the AMQP
 * {@code messageId} header. Headers are metadata a broker may or may not preserve
 * across some topologies; the body is what the outbox row recorded, and the
 * idempotency key must survive exactly as it was written.
 */
public class QuotaGrantEvent {

    private String eventId;
    private Long orderId;
    private Long userId;
    private Long modelId;
    private Long tokenCount;
    private Long amountCents;
    /** Epoch millis when the payment transaction committed. Traceability only. */
    private Long occurredAt;

    public QuotaGrantEvent() {
    }

    public QuotaGrantEvent(String eventId, Long orderId, Long userId, Long modelId,
                           Long tokenCount, Long amountCents, Long occurredAt) {
        this.eventId = eventId;
        this.orderId = orderId;
        this.userId = userId;
        this.modelId = modelId;
        this.tokenCount = tokenCount;
        this.amountCents = amountCents;
        this.occurredAt = occurredAt;
    }

    public String getEventId() { return eventId; }
    public void setEventId(String eventId) { this.eventId = eventId; }

    public Long getOrderId() { return orderId; }
    public void setOrderId(Long orderId) { this.orderId = orderId; }

    public Long getUserId() { return userId; }
    public void setUserId(Long userId) { this.userId = userId; }

    public Long getModelId() { return modelId; }
    public void setModelId(Long modelId) { this.modelId = modelId; }

    public Long getTokenCount() { return tokenCount; }
    public void setTokenCount(Long tokenCount) { this.tokenCount = tokenCount; }

    public Long getAmountCents() { return amountCents; }
    public void setAmountCents(Long amountCents) { this.amountCents = amountCents; }

    public Long getOccurredAt() { return occurredAt; }
    public void setOccurredAt(Long occurredAt) { this.occurredAt = occurredAt; }
}
