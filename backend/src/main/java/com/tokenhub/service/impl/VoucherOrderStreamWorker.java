package com.tokenhub.service.impl;

import com.tokenhub.entity.VoucherOrder;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.stream.*;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StreamOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Component
public class VoucherOrderStreamWorker implements SmartLifecycle {
    private static final Logger LOG = LoggerFactory.getLogger(VoucherOrderStreamWorker.class);
    public static final String STREAM = "stream.orders";
    private static final String GROUP = "g1";
    private final String streamName;
    private final String failures;
    private final byte[] streamBytes;
    private final boolean tokenMode;
    private final boolean v06;
    private final TokenDecision decisions;
    private final TokenOrderTransactionService tokenTransactions;
    private static final int MAX_DELIVERIES = 8;
    private static final int PAGE_SIZE = 32;
    private static final DefaultRedisScript<Long> ARCHIVE = new DefaultRedisScript<>();
    static {
        ARCHIVE.setLocation(new ClassPathResource("archive-order-failure.lua"));
        ARCHIVE.setResultType(Long.class);
    }

    private final StringRedisTemplate redis;
    private final RedissonClient redisson;
    private final VoucherOrderTransactionService transactions;
    private final boolean enabled;
    private final long minIdleMs;
    private final String name = "orders-" + UUID.randomUUID();
    private volatile boolean running;
    private volatile boolean ready;
    private Thread thread;
    private String cursor;

    public VoucherOrderStreamWorker(StringRedisTemplate redis, RedissonClient redisson,
            VoucherOrderTransactionService transactions, TokenOrderTransactionService tokenTransactions, TokenDecision decisions,
            @Value("${tokenhub.orders.domain-v06:false}") boolean v06,
            @Value("${tokenhub.orders.domain-v05:false}") boolean tokenMode,
            @Value("${tokenhub.orders.enabled:false}") boolean enabled,
            @Value("${tokenhub.orders.pending-min-idle-ms:30000}") long minIdleMs) {
        if (minIdleMs < 1000 || minIdleMs > 300000) throw new IllegalArgumentException("Invalid pending minimum idle");
        this.redis = redis;
        this.redisson = redisson;
        this.transactions = transactions;
        this.tokenTransactions = tokenTransactions;
        this.tokenMode = tokenMode;
        this.v06=v06;
        this.decisions=decisions;
        this.streamName = v06 ? com.tokenhub.utils.RedisConstants.TOKEN_STREAM_V2 : tokenMode ? com.tokenhub.utils.RedisConstants.TOKEN_STREAM : STREAM;
        this.failures = streamName + ":failures:" + GROUP;
        this.streamBytes = streamName.getBytes(StandardCharsets.UTF_8);
        this.enabled = enabled;
        this.minIdleMs = minIdleMs;
    }

    public boolean isV06() { return v06; }
    public boolean isTokenMode() { return tokenMode; }
    public boolean isReady() { return running && ready; }
    @Override public boolean isRunning() { return running; }
    @Override public int getPhase() { return Integer.MAX_VALUE; }

    @Override public synchronized void start() {
        if (!enabled || running || (thread != null && thread.isAlive())) return;
        running = true;
        thread = new Thread(this::loop, name);
        thread.setDaemon(true);
        thread.start();
    }

    @Override public synchronized void stop() {
        running = false;
        ready = false;
        // Let a database transaction finish if possible; an unacknowledged message stays recoverable.
        if (thread != null) {
            try {
                thread.join(2500L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void loop() {
        long backoff = 1000L;
        long nextScan = 0;
        try {
            while (running) {
                try {
                    if (!ready) {
                        createGroup();
                        ready = running;
                        nextScan = 0;
                        cursor = null;
                    }
                    if (!running) break;
                    if (nextScan == 0 || System.nanoTime() - nextScan >= 0) {
                        recoverPending();
                        nextScan = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                    }
                    List<MapRecord<String, Object, Object>> rows = stream().read(Consumer.from(GROUP, name),
                            StreamReadOptions.empty().count(1).block(Duration.ofSeconds(1)),
                            StreamOffset.create(streamName, ReadOffset.lastConsumed()));
                    if (rows != null) for (MapRecord<String, Object, Object> row : rows) process(row, 1L);
                    backoff = 1000L;
                } catch (RuntimeException e) {
                    if (!running) break;
                    ready = false;
                    LOG.warn("Order worker unavailable: consumer={}, retryInMs={}", name, backoff, e);
                    Thread.sleep(backoff);
                    backoff = Math.min(30000L, backoff * 2);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            ready = false;
            running = false;
        }
    }

    private void createGroup() {
        try {
            redis.execute((RedisCallback<String>) connection -> connection.streamCommands()
                    .xGroupCreate(streamBytes, GROUP, ReadOffset.from("0-0"), true));
            LOG.info("Order stream group created from 0-0: group={}, consumer={}", GROUP, name);
        } catch (RuntimeException e) {
            for (Throwable cause = e; cause != null; cause = cause.getCause()) {
                if (cause.getMessage() != null && cause.getMessage().startsWith("BUSYGROUP")) {
                    LOG.info("Using existing order stream group: group={}, consumer={}", GROUP, name);
                    return;
                }
            }
            throw e;
        }
    }

    private StreamOperations<String, Object, Object> stream() { return redis.opsForStream(); }

    private void recoverPending() {
        Range<String> range = cursor == null ? Range.unbounded() : Range.rightUnbounded(Range.Bound.inclusive(cursor));
        PendingMessages page = stream().pending(streamName, GROUP, range, PAGE_SIZE + 1);
        String previous = cursor;
        int visited = 0;
        int claimed = 0;
        if (page != null) for (PendingMessage item : page) {
            if (!running) return;
            if (item.getIdAsString().equals(previous)) continue;
            cursor = item.getIdAsString();
            long deliveries = item.getTotalDeliveryCount();
            long delay = minIdleMs * (1L << (int) Math.min(3L, Math.max(0L, deliveries - 1L)));
            visited++;
            if (item.getElapsedTimeSinceLastDelivery().toMillis() >= delay) {
                List<ByteRecord> records = redis.execute((RedisCallback<List<ByteRecord>>) connection ->
                        connection.streamCommands().xClaim(streamBytes, GROUP, name, Duration.ofMillis(delay), item.getId()));
                if (records != null) for (ByteRecord record : records) {
                    claimed++;
                    process(stream().deserializeRecord(record), deliveries + 1);
                }
            }
            // Interleave pending with fresh messages even when the head is repeatedly failing.
            if (claimed >= 4) return;
        }
        if (visited < PAGE_SIZE) cursor = null;
    }

    private void process(MapRecord<String, Object, Object> row, long attempt) {
        String messageId = row.getId().getValue();
        RLock deliveryLock = redisson.getLock("lock:order:message:" + messageId);
        if (!deliveryLock.tryLock()) return; // Another worker is still handling this exact message.
        try {
            long id, user, subject, version;
            try {
                if (tokenMode && !(v06?"2":"1").equals(value(row,"schemaVersion"))) throw new IllegalArgumentException("Invalid schema version");
                id = positiveId(row,"id"); user=positiveId(row,"userId");
                subject=positiveId(row,tokenMode ? "activityId" : "voucherId");
                version=tokenMode ? positiveId(row,"activityVersion") : 0L;
            } catch (IllegalArgumentException e) {
                archive(row, attempt, "INVALID_MESSAGE");
                return;
            }
            RLock userLock = redisson.getLock((tokenMode ? "lock:token:order:" : "lock:order:") + user);
            if (!userLock.tryLock()) {
                retryOrArchive(row, attempt, "LOCK_BUSY", null);
                return;
            }
            try {
                VoucherOrderTransactionService.Outcome outcome;
                try {
                    if (tokenMode) {
                        String receipt = redis.opsForValue().get(com.tokenhub.utils.RedisConstants.tokenReceiptKey(Long.toString(id)));
                        if (!(user + ":" + subject + ":" + version + ":RESERVED").equals(receipt)) {
                            archive(row, attempt, "RESERVATION_MISMATCH");
                            return;
                        }
                        outcome = tokenTransactions.create(id,user,subject,version,v06);
                        if (v06 && (outcome == VoucherOrderTransactionService.Outcome.STOCK_UNAVAILABLE || outcome == VoucherOrderTransactionService.Outcome.ALREADY_PURCHASED)) {
                            if (!decisions.terminate(id,user,subject,version,outcome.name())) {
                                retryOrArchive(row,attempt,"DECISION_CHANGED",null);
                                return;
                            }
                        }
                    } else {
                        outcome = transactions.createOrder(new VoucherOrder().setId(id).setUserId(user).setVoucherId(subject));
                    } // Spring proxy returns after transaction commit.
                } catch (RuntimeException e) {
                    retryOrArchive(row, attempt, "TRANSACTION_FAILED", e);
                    return;
                }
                switch (outcome) {
                    case CREATED:
                    case ALREADY_COMMITTED:
                        stream().acknowledge(streamName, GROUP, row.getId());
                        LOG.info("Order processed: message={}, order={}, outcome={}", messageId, id, outcome);
                        break;
                    default:
                        archive(row, attempt, outcome.name());
                }
            } finally {
                userLock.unlock();
            }
        } finally {
            deliveryLock.unlock();
        }
    }

    private void retryOrArchive(MapRecord<String, Object, Object> row, long attempt, String reason, RuntimeException e) {
        if (!v06 && attempt >= MAX_DELIVERIES) {
            archive(row, attempt, "RETRY_EXHAUSTED:" + reason);
        } else {
            LOG.warn("Order pending: message={}, order={}, attempt={}, reason={}, errorType={}",
                    row.getId(), row.getValue().get("id"), attempt, reason, e == null ? "-" : e.getClass().getSimpleName());
        }
    }

    private void archive(MapRecord<String, Object, Object> row, long attempt, String reason) {
        String user=value(row,"userId"), id=value(row,"id");
        String evidence=tokenMode ? com.tokenhub.utils.RedisConstants.tokenStateKey(user,id)
                : com.tokenhub.utils.RedisConstants.orderStateKey(user,id);
        if (Long.valueOf(1L).equals(redis.execute(ARCHIVE, Arrays.asList(streamName,failures,evidence), GROUP,
                row.getId().getValue(), reason, Long.toString(attempt), id,user,
                value(row, tokenMode ? "activityId" : "voucherId"), tokenMode ? value(row,"activityVersion") : "",
                v06 ? "2" : tokenMode ? "1" : "0"))) {
            LOG.error("Order requires reconciliation: message={}, order={}, attempt={}, reason={}",
                    row.getId(), row.getValue().get("id"), attempt, reason);
        }
    }

    private static long positiveId(MapRecord<String, Object, Object> row, String field) {
        long id = Long.parseLong(value(row, field));
        if (id < 1) throw new IllegalArgumentException("Non-positive order field: " + field);
        return id;
    }

    private static String value(MapRecord<String, Object, Object> row, String field) {
        Object value = row.getValue().get(field);
        return value == null ? "" : value.toString();
    }
}
