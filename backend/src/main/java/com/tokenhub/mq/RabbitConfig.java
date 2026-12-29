package com.tokenhub.mq;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

import static com.tokenhub.mq.RabbitNames.*;

/**
 * RabbitMQ topology, publisher and consumer wiring for the quota-grant path.
 *
 * <p>Scope: this class knows about exactly one event. The seckill path keeps using
 * Redis Stream (see {@code VoucherOrderStreamWorker}); moving a working, tested
 * consumer onto a broker would be churn, not progress.
 *
 * <h3>Why three queues instead of "retry in memory"</h3>
 * A transient failure (deadlock, connection reset, lock wait timeout) should not
 * consume a message nor spin. It should wait somewhere durable and come back. The
 * retry queue is a plain queue with {@code x-message-ttl}: a message sent there is
 * invisible for the TTL and is then dead lettered back to the work exchange. The
 * alternative - sleeping inside the consumer - blocks that channel's prefetch and
 * turns a one-message problem into a stalled consumer.
 *
 * <p>The retry queue is deliberately NOT the same queue as the work queue with a
 * {@code requeue=true} nack. {@code basicNack(requeue=true)} puts the message
 * straight back at the head of the queue with no delay, so a poison message
 * saturates the consumer at full CPU and starves every healthy message behind it.
 * The requirement is "bounded retry, never infinite requeue"; this topology makes
 * the bound a property of the code that decides to republish, and unbounded requeue
 * impossible because nothing in this package ever calls {@code basicNack(_, true)}.
 *
 * <h3>Why Publisher Returns are enabled</h3>
 * Publisher Confirms only say "the broker took ownership of the frame". If the
 * exchange exists but no queue is bound to the routing key, the broker still acks -
 * the message is then discarded silently. That is the single most common way an
 * outbox reports SENT for a message nobody will ever process. {@code mandatory=true}
 * plus {@code publisher-returns} makes the broker send the message back instead, and
 * {@link OutboxDispatcher} treats a returned message as a failure.
 */
@Configuration
// Scheduling is enabled here rather than borrowed from TokenStockScheduler, which is
// @ConditionalOnProperty(tokenhub.orders.domain-v06). The outbox dispatcher must run in
// every profile that can take a payment; inheriting the switch from an unrelated V0.5
// feature would make "no grants delivered" depend on whether that feature is enabled.
@EnableScheduling
public class RabbitConfig {

    @Value("${tokenhub.outbox.retry-ttl-ms:10000}")
    private long retryTtlMs;

    @Value("${tokenhub.outbox.prefetch:8}")
    private int prefetch;

    /**
     * Consumers on the grant queue. Kept at 1 unless a measurement says the grant spends
     * time outside the account row lock: with one hot account, extra consumers mostly queue
     * on that lock, and they make the "which consumer" story harder to reason about for a
     * throughput gain that may not exist.
     */
    @Value("${tokenhub.outbox.consumer-concurrency:1}")
    private int consumerConcurrency;

    /**
     * Queue implementation. {@code classic} (default) or {@code quorum}.
     *
     * <p>This is a knob rather than a hard choice because the answer depends on
     * deployment, not on the code: a quorum queue is replicated across brokers and
     * survives the loss of the node holding it, but it fsyncs per message and cannot
     * be evaluated on a single node. The V0.7 acceptance environment is one broker, so
     * classic durable queues are used there; the audit that accompanies this change
     * declares a quorum topology once to prove the code path works, then reverts.
     *
     * <p>Whatever this is set to, it is part of the queue's identity: declaring an
     * existing queue with a different {@code x-queue-type} fails with
     * PRECONDITION_FAILED and the listener never starts. Changing it therefore requires
     * deleting the queues first, which is exactly the same constraint the retry TTL
     * already has.
     */
    @Value("${tokenhub.outbox.queue-type:classic}")
    private String queueType;

    private QueueBuilder durableQueue(String name) {
        QueueBuilder builder = QueueBuilder.durable(name);
        if ("quorum".equalsIgnoreCase(queueType)) {
            builder.quorum();
        }
        return builder;
    }

    @Bean
    public TopicExchange eventsExchange() {
        // durable, not auto-delete: the topology must survive a broker restart,
        // otherwise a restart silently unroutes every published message.
        return new TopicExchange(EXCHANGE_EVENTS, true, false);
    }

    @Bean
    public DirectExchange deadLetterExchange() {
        return new DirectExchange(EXCHANGE_DLX, true, false);
    }

    @Bean
    public Queue grantQueue() {
        return durableQueue(QUEUE_GRANT)
                // When the listener gives up, it republishes to the DLX itself rather
                // than nacking. These arguments are the safety net for the case where
                // that code path is not reached (e.g. the container rejects a message
                // before the listener body runs, such as a conversion failure).
                .deadLetterExchange(EXCHANGE_DLX)
                .deadLetterRoutingKey(RK_GRANT_DLQ)
                .build();
    }

    @Bean
    public Queue grantRetryQueue() {
        return durableQueue(QUEUE_GRANT_RETRY)
                .ttl((int) retryTtlMs)
                // Expired -> back to the work exchange with the work routing key.
                // Headers (including our retry counter) survive the dead lettering,
                // which is how attempt N+1 knows it is not attempt 1.
                .deadLetterExchange(EXCHANGE_EVENTS)
                .deadLetterRoutingKey(RK_GRANT)
                .build();
    }

    @Bean
    public Queue grantDeadLetterQueue() {
        return durableQueue(QUEUE_GRANT_DLQ).build();
    }

    @Bean
    public Binding grantBinding() {
        return BindingBuilder.bind(grantQueue()).to(eventsExchange()).with(RK_GRANT);
    }

    @Bean
    public Binding grantRetryBinding() {
        return BindingBuilder.bind(grantRetryQueue()).to(eventsExchange()).with(RK_GRANT_RETRY);
    }

    @Bean
    public Binding grantDeadLetterBinding() {
        return BindingBuilder.bind(grantDeadLetterQueue()).to(deadLetterExchange()).with(RK_GRANT_DLQ);
    }

    /**
     * Shared JSON mapper for payloads stored by the outbox and read by the consumer.
     *
     * <p>Unknown properties are ignored on purpose: the payload is the durable record
     * of an event, and a consumer older than the row it is reading must not fail on a
     * field it has never heard of. This is also what makes the "message content is
     * byte-identical to the outbox row" property safe to rely on for debugging.
     */
    @Bean("outboxObjectMapper")
    public ObjectMapper outboxObjectMapper() {
        return new ObjectMapper()
                .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    }

    /**
     * Template used by the dispatcher.
     *
     * <p>{@code mandatory} is what turns an unroutable message into a
     * {@code basic.return} instead of a silent drop, and it must be set on the
     * template - a per-message mandatory flag would be easy to forget at one call
     * site, and forgetting it is invisible.
     */
    @Bean
    public RabbitTemplate outboxRabbitTemplate(ConnectionFactory connectionFactory) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMandatory(true);
        // The dispatcher awaits the confirm future per message, so the callbacks here
        // are only a safety net for messages published outside that path.
        template.setConfirmCallback((correlation, ack, reason) -> {
            if (!ack && correlation != null) {
                System.err.println("RABBIT_CONFIRM_NACK event=" + correlation.getId() + " reason=" + reason);
            }
        });
        template.setReturnCallback((message, replyCode, replyText, exchange, routingKey) ->
                System.err.println("RABBIT_RETURNED event=" + message.getMessageProperties().getMessageId()
                        + " reply=" + replyCode + " " + replyText
                        + " exchange=" + exchange + " rk=" + routingKey));
        return template;
    }

    /**
     * Container factory for consumers that manage acknowledgement themselves.
     *
     * <p>{@code MANUAL} is the whole point: Spring would otherwise ack as soon as the
     * listener method returns, which is before the surrounding transaction is known
     * to have committed if the method is not the transactional boundary. Acks are
     * issued explicitly in {@code QuotaGrantListener} after the service method has
     * committed, so "acked" implies "durably granted".
     *
     * <p>{@code defaultRequeueRejected(false)} is a second line of defence against
     * infinite requeue: if anything ever throws out of a listener without our own
     * handling, the message is dead lettered rather than spun on.
     */
    @Bean("manualAckContainerFactory")
    public SimpleRabbitListenerContainerFactory manualAckContainerFactory(
            ConnectionFactory connectionFactory) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setAcknowledgeMode(org.springframework.amqp.core.AcknowledgeMode.MANUAL);
        factory.setPrefetchCount(prefetch);
        factory.setConcurrentConsumers(consumerConcurrency);
        factory.setMaxConcurrentConsumers(Math.max(consumerConcurrency, 4));
        factory.setDefaultRequeueRejected(false);
        // Do not refuse to start when the broker is down. The application must still
        // be able to take payments while RabbitMQ is unavailable - the outbox rows
        // accumulate in MySQL and are delivered when it returns. Failing startup would
        // turn a broker outage into a full outage.
        factory.setMissingQueuesFatal(false);
        return factory;
    }
}
