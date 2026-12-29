package com.tokenhub.mq;

/**
 * Fixed names for the V0.7 topology.
 *
 * <p>Centralised so that the dispatcher, the listener and the acceptance scripts
 * cannot drift apart by a single character. A routing key typo is silent: the
 * message is published, the broker confirms it, and nothing consumes it. The only
 * thing that catches that class of bug is Publisher Returns, and Returns only work
 * when {@code mandatory} is set and someone reads the result.
 */
public final class RabbitNames {

    /** Durable topic exchange carrying business events. */
    public static final String EXCHANGE_EVENTS = "tokenhub.events";

    /** Durable direct exchange that dead letters are parked behind. */
    public static final String EXCHANGE_DLX = "tokenhub.dlx";

    /** Main work queue for quota grants. */
    public static final String QUEUE_GRANT = "tokenhub.quota.grant";

    /** Delay queue: holds a failed message for a TTL, then dead letters it back. */
    public static final String QUEUE_GRANT_RETRY = "tokenhub.quota.grant.retry";

    /** Terminal queue for messages that must not be retried automatically. */
    public static final String QUEUE_GRANT_DLQ = "tokenhub.quota.grant.dlq";

    /** "A payment succeeded, please deliver the quota." */
    public static final String RK_GRANT = "quota.grant.requested";

    /** Routing key into the delay queue. */
    public static final String RK_GRANT_RETRY = "quota.grant.retry";

    /** Routing key into the dead letter queue. */
    public static final String RK_GRANT_DLQ = "quota.grant.dead";

    /** Header carrying our own retry counter, independent of the broker's x-death. */
    public static final String HEADER_RETRY = "x-tokenhub-retry";

    /** Aggregate / event type constants stored in token_outbox. */
    public static final String AGGREGATE_ORDER = "TOKEN_ORDER";
    public static final String EVENT_QUOTA_GRANT = "QUOTA_GRANT_REQUESTED";

    private RabbitNames() {
    }
}
