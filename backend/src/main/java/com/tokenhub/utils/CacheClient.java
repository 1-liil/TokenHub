package com.tokenhub.utils;

import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import javax.annotation.PreDestroy;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

@Slf4j
@Component
public class CacheClient {
    private final StringRedisTemplate redis;
    private final RedissonClient locks;
    private final ExecutorService rebuild = new ThreadPoolExecutor(2, 2, 0, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(32), new ThreadPoolExecutor.AbortPolicy());
    private final java.util.Set<String> queued = Collections.newSetFromMap(new ConcurrentHashMap<String, Boolean>());

    /**
     * 降级通道：完全 miss 且拿不到重建锁时，允许有限数量的请求直接查库。
     *
     * <p>没有它，冷启动的失败模式是"等 3 秒然后报错"；有了它，正常数据库可用时冷启动应该成功。
     * 但它必须是**有界**的：如果所有拿不到锁的请求都直接回源，那 Redis 一挂就等于把
     * 全部流量灌进数据库——那比返回错误更糟，因为它会把数据库也拖死。
     *
     * <p>三层限制：信号量限制同时在飞的降级请求数；有界等待避免线程堆积；
     * 线程池拒绝策略在队列满时立刻失败，而不是无限排队。
     */
    private final Semaphore degradePermits;
    /** 所有回源查询共用这一个池：正常重建、异步重建、降级都走它，于是"同时在飞的
     *  数据库查询"只有一个上限，不会因为三条路径各自开池而三倍放大。 */
    private final ExecutorService fetchPool;
    private final long lockWaitMs;
    private final long degradeWaitMs;
    private final long fetchBudgetMs;
    private final int degradeConcurrency;
    private final AtomicLong degradeTotal = new AtomicLong();
    private final AtomicLong fetchTimeouts = new AtomicLong();
    /** 同 key 正在进行的回源；leader 查库，follower 等结果（单实例内合并）。 */
    private final ConcurrentHashMap<String, CompletableFuture<Object>> inflightFetches =
            new ConcurrentHashMap<>();

    public CacheClient(StringRedisTemplate redis, RedissonClient locks,
                       @Value("${tokenhub.cache.lock-wait-ms:800}") long lockWaitMs,
                       @Value("${tokenhub.cache.fetch-concurrency:20}") int fetchConcurrency,
                       @Value("${tokenhub.cache.degrade-concurrency:8}") int degradeConcurrency,
                       @Value("${tokenhub.cache.degrade-wait-ms:200}") long degradeWaitMs,
                       @Value("${tokenhub.cache.fetch-budget-ms:2000}") long fetchBudgetMs) {
        this.redis = redis;
        this.locks = locks;
        this.lockWaitMs = lockWaitMs;
        this.degradeWaitMs = degradeWaitMs;
        this.fetchBudgetMs = fetchBudgetMs;
        this.degradeConcurrency = degradeConcurrency;
        this.degradePermits = new Semaphore(degradeConcurrency);
        this.fetchPool = new ThreadPoolExecutor(
                fetchConcurrency, fetchConcurrency, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(fetchConcurrency * 2),
                new ThreadFactory() {
                    private final AtomicLong seq = new AtomicLong();

                    @Override
                    public Thread newThread(Runnable task) {
                        Thread thread = new Thread(task, "cache-fetch-" + seq.incrementAndGet());
                        thread.setDaemon(true);
                        return thread;
                    }
                },
                new ThreadPoolExecutor.AbortPolicy());
    }

    @PreDestroy void stop() {
        rebuild.shutdownNow();
        fetchPool.shutdownNow();
    }

    public void setWithLogicalExpire(String key, Object value, Long time, TimeUnit unit) {
        if (value == null) {
            redis.opsForValue().set(key, "", RedisConstants.CACHE_NULL_TTL, TimeUnit.MINUTES);
            return;
        }
        long seconds = Math.max(1, unit.toSeconds(time));
        RedisData entry = new RedisData();
        entry.setData(value);
        entry.setExpireTime(LocalDateTime.now().plusSeconds(seconds));
        redis.opsForValue().set(key, JSONUtil.toJsonStr(entry), seconds + Math.max(300, seconds), TimeUnit.SECONDS);
    }

    public <R, ID> R queryWithLogicalExpire(String prefix, ID id, Class<R> type, Function<ID, R> db,
                                            Long time, TimeUnit unit) {
        String key = prefix + id;
        String raw = redis.opsForValue().get(key);
        Entry<R> hit = decode(raw, type);
        if (hit != null) {
            if (hit.stale) limitLegacyLifetime(key, raw);
            if (hit.stale && queued.add(key)) {
                try {
                    rebuild.execute(() -> {
                        try { reload(key, raw, id, type, db, time, unit, false); }
                        catch (RuntimeException e) { log.warn("Cache rebuild failed: {}", key, e); }
                        finally { queued.remove(key); }
                    });
                } catch (RejectedExecutionException e) { queued.remove(key); }
            }
            return hit.data;
        }
        return reload(key, raw, id, type, db, time, unit, true);
    }

    private static final org.springframework.data.redis.core.script.DefaultRedisScript<Long> LIMIT_LEGACY =
            new org.springframework.data.redis.core.script.DefaultRedisScript<>(
                "if redis.call('GET',KEYS[1]) == ARGV[1] and redis.call('TTL',KEYS[1]) == -1 then " +
                "return redis.call('EXPIRE',KEYS[1],300) end return 0", Long.class);

    private void limitLegacyLifetime(String key, String raw) {
        redis.execute(LIMIT_LEGACY, Collections.singletonList(key), raw);
    }

    public RLock lockFor(String key) { return locks.getLock("lock:cache:" + key); }

    public void invalidate(String key) {
        RLock lock = lockFor(key);
        lock.lock();
        try { redis.delete(key); }
        finally { if (lock.isHeldByCurrentThread()) lock.unlock(); }
    }

    /**
     * 重建缓存。拿不到锁时不再直接失败，而是分三步退让。
     *
     * <h3>修复前的问题</h3>
     * 缓存为空（完全 miss）且重建锁被别人持有时，原实现等 3 秒后抛
     * {@code IllegalStateException}，被全局异常处理器翻成 HTTP 200 + "服务器异常"。
     * 压测证据：20 并发同时冷启动、锁被占用 30 秒，20/20 失败、P50 3043 ms。
     *
     * <h3>现在的三步</h3>
     * <ol>
     *   <li><b>重查</b>：拿不到锁，先再读一次 Redis。别人很可能已经重建完，
     *       这一步把绝大多数竞争消掉了，且不产生任何数据库访问。</li>
     *   <li><b>返回旧值</b>：重查拿到的是 stale 数据也返回。逻辑过期的语义就是
     *       "过期后仍然可用，后台再更新"，此时抛错反而是对语义的违背。</li>
     *   <li><b>受限降级</b>：仍然没有值，才走 {@link #degrade}——有并发上限、
     *       有等待上限、有查询超时。**不是**所有失败请求无条件回源。</li>
     * </ol>
     *
     * <p>异步重建路径（{@code wait=false}）行为不变：拿不到锁直接放弃，
     * 由下一个请求再试，绝不阻塞业务线程。
     *
     * <h3>为什么等锁上限是 800 ms 而不是 3 s</h3>
     * 等待的意义是"别人可能马上就重建完了"——一次索引查询在这个数据集上是 1~5 ms，
     * 800 ms 已经是它的百倍余量。超过 800 ms 还没等到，说明对方要么查库异常慢、
     * 要么锁泄漏了，继续等只是在把延迟加给用户，而不是在避免一次数据库查询。
     * 原实现等 3 秒，冷启动故障时用户的体感就是"卡三秒然后报错"；
     * 修复后是"最多卡 800 ms，然后降级查库成功"。
     */
    private <R, ID> R reload(String key, String before, ID id, Class<R> type, Function<ID, R> db,
                             Long time, TimeUnit unit, boolean wait) {
        RLock lock = lockFor(key);
        boolean locked;
        try {
            // No fixed lease: Redisson renews ownership while the application is still doing IO.
            locked = wait ? lock.tryLock(lockWaitMs, TimeUnit.MILLISECONDS) : lock.tryLock();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted during cache lookup", e);
        }

        if (!locked) {
            Entry<R> latest = decode(redis.opsForValue().get(key), type);
            if (latest != null) {
                // 新鲜或 stale 都可以返回：调用方要的是"一个可用的值"，不是"一个刚写的值"。
                return latest.data;
            }
            if (!wait) {
                return null;
            }
            return degrade(key, id, type, db);
        }

        try {
            String current = redis.opsForValue().get(key);
            Entry<R> latest = decode(current, type);
            // 双检保留：排队等锁期间别人可能已经重建完，此时不该再查一次库，
            // 更不该用自己手里的旧结果覆盖对方刚写入的新值。
            if (latest != null && (!latest.stale || !java.util.Objects.equals(before, current))) {
                return latest.data;
            }
            R row = fetchOnce(key, id, db);
            if (lock.isHeldByCurrentThread()) setWithLogicalExpire(key, row, time, unit);
            return row;
        } finally {
            try { if (lock.isHeldByCurrentThread()) lock.unlock(); }
            catch (IllegalMonitorStateException e) { log.warn("Cache lock expired before unlock: {}", key); }
        }
    }

    /**
     * 降级查询：拿不到重建锁、缓存又为空时的最后一条路。
     *
     * <p><b>为什么不写缓存。</b>没有拿到重建锁就没有顺序保证：这次查库可能读到旧数据，
     * 而别人可能已经写入新数据，写回就成了"旧值覆盖新值"。所以降级只读不写，
     * 让缓存留空，交给下一次拿到锁的请求去重建。
     *
     * <p><b>为什么要有并发上限。</b>Redis 挂掉或大面积过期时，所有请求都会走到这里。
     * 如果不限并发，等于把缓存层的故障直接放大成数据库的全量回源——那会把数据库一起拖垮，
     * 比返回 503 严重得多。上限的意义是"宁可拒绝一部分，也不让下游雪崩"。
     *
     * <p><b>拿到许可后重读一次缓存。</b>等许可的这 200 ms 里，别的请求可能已经重建成功；
     * 先看一眼能把这部分流量直接消掉，是成本最低的请求合并。
     */
    private <R, ID> R degrade(String key, ID id, Class<R> type, Function<ID, R> db) {
        boolean permit;
        try {
            permit = degradePermits.tryAcquire(degradeWaitMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for degrade permit", e);
        }
        if (!permit) {
            throw new CacheRebuildBusyException(key, "降级并发已达上限");
        }
        long started = System.nanoTime();
        int available = degradePermits.availablePermits();
        try {
            Entry<R> latest = decode(redis.opsForValue().get(key), type);
            if (latest != null) {
                return latest.data;
            }
            R row = fetchOnce(key, id, db);
            long waited = (System.nanoTime() - started) / 1_000_000L;
            log.warn("CACHE_DEGRADE key={} inflight={} waitMs={} ok=true",
                    key, Math.max(0, degradeConcurrency - available - 1), waited);
            degradeTotal.incrementAndGet();
            return row;
        } finally {
            degradePermits.release();
        }
    }

    /**
     * 回源，同一 key 只放一个请求到数据库。
     *
     * <h3>为什么需要合并</h3>
     * 上一轮实测：500 并发、信号量上限 15，累计回源 <b>431 次</b>。信号量限制的是"同时"
     * 在飞的查询数，不是"总共"要查几次——15 个并发跑 500 个请求，每个都查一次库，
     * 只是分成了 15 批。对一个 key 来说，这 431 次查询的输入和输出完全相同。
     *
     * <h3>怎么合并</h3>
     * 第一个到达的请求成为 leader，负责真正查库；同 key 的其余请求等待它的结果
     * （{@code CompletableFuture}）。leader 完成或失败后，等待者拿到同一个结果或同一个异常。
     * 合并发生在**单实例内**，跨实例仍各查各的——这一点写在报告里，不假装它是全局的。
     *
     * <h3>为什么合并不会返回旧值</h3>
     * 合并的粒度是一次查询：等待者拿到的是同一时刻、同一条 SQL 的结果，
     * 不存在"A 查到旧值、B 查到新值"的混用。缓存是否会旧值覆盖，由调用方（是否持锁）决定，
     * 与合并无关。
     */
    @SuppressWarnings("unchecked")
    private <R, ID> R fetchOnce(String key, ID id, Function<ID, R> db) {
        CompletableFuture<Object> mine = new CompletableFuture<>();
        CompletableFuture<Object> leader = inflightFetches.putIfAbsent(key, mine);
        if (leader != null) {
            try {
                return (R) leader.get(fetchBudgetMs, TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                throw new CacheRebuildBusyException(key, "等待同 Key 回源超时");
            } catch (ExecutionException e) {
                Throwable cause = e.getCause() == null ? e : e.getCause();
                if (cause instanceof CacheRebuildBusyException) {
                    throw (CacheRebuildBusyException) cause;
                }
                throw new CacheRebuildBusyException(key,
                        "同 Key 回源失败:" + cause.getClass().getSimpleName());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("等待同 Key 回源被中断: " + key, e);
            }
        }
        try {
            R row = fetchWithBudget(key, id, db);
            mine.complete(row);
            return row;
        } catch (RuntimeException e) {
            mine.completeExceptionally(e);
            throw e;
        } finally {
            inflightFetches.remove(key, mine);
        }
    }

    /**
     * 真正执行一次带预算的数据库查询。
     *
     * <p>预算是**必须**的，而且不能只加在降级路径上。上一轮的事故正是这样发生的：
     * 降级路径有 3.5 s 保护，但拿锁成功的那条路径直接调 {@code db.apply}，
     * 数据库不可用时它卡在 Hikari 的 {@code connectionTimeout=30000} 上——
     * 20 个并发里有 1 个请求等了 <b>30 秒</b>才返回。连接池获取超时既不是 JDBC
     * 网络超时也不是 SQL 执行超时，它在数据源层，缓存代码必须自己划这条线。
     *
     * <p><b>中断的真实边界（重要）。</b>{@code future.cancel(true)} 只是让调用方提前返回，
     * <b>无法中断 JDBC</b>：驱动不响应线程中断，底层查询会一直占到 Hikari connectionTimeout
     * 或 socketTimeout 才退出。所以这里的保证是"调用方在 2 秒内拿到结果或错误"，
     * 不是"数据库操作在 2 秒内停止"。因此线程池大小就是"最多有多少个查询会卡住"，
     * 它是一个硬上限，测试里专门验证了这一点（见报告的"超时后资源释放"）。
     */
    private <R, ID> R fetchWithBudget(String key, ID id, Function<ID, R> db) {
        Future<R> future;
        try {
            future = fetchPool.submit(() -> db.apply(id));
        } catch (RejectedExecutionException e) {
            log.error("CACHE_FETCH_REJECTED key={}", key);
            throw new CacheRebuildBusyException(key, "回源并发已满");
        }
        try {
            return future.get(fetchBudgetMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            boolean cancelled = future.cancel(true);
            fetchTimeouts.incrementAndGet();
            int active = fetchPool instanceof ThreadPoolExecutor
                    ? ((ThreadPoolExecutor) fetchPool).getActiveCount() : -1;
            log.error("CACHE_FETCH_TIMEOUT key={} budgetMs={} cancelled={} activeFetches={} "
                            + "note=jdbc-ignores-interrupt, query keeps its connection until the "
                            + "driver or pool times out",
                    key, fetchBudgetMs, cancelled, active);
            throw new CacheRebuildBusyException(key, "回源超时");
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            log.error("CACHE_FETCH_FAILED key={} error={}", key, String.valueOf(cause));
            throw new CacheRebuildBusyException(key,
                    "回源失败:" + cause.getClass().getSimpleName());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("回源被中断: " + key, e);
        }
    }

    /** 供诊断使用：降级通道累计放行的查询次数。 */
    public long degradeCount() {
        return degradeTotal.get();
    }

    private <R> Entry<R> decode(String raw, Class<R> type) {
        if (raw == null) return null;
        if (raw.isEmpty()) return new Entry<>(null, false);
        try {
            JSONObject json = JSONUtil.parseObj(raw);
            if (!json.containsKey("expireTime") && !json.containsKey("data")) {
                if (json.isEmpty() || !json.containsKey("id")) return null;
                return new Entry<>(JSONUtil.toBean(json, type), true);
            }
            RedisData wrapper = JSONUtil.toBean(json, RedisData.class);
            if (!(wrapper.getData() instanceof JSONObject) || wrapper.getExpireTime() == null) return null;
            return new Entry<>(JSONUtil.toBean((JSONObject) wrapper.getData(), type),
                    !wrapper.getExpireTime().isAfter(LocalDateTime.now()));
        } catch (RuntimeException e) {
            log.debug("Incompatible cache entry; falling back to database", e);
            return null;
        }
    }

    private static final class Entry<R> {
        final R data;
        final boolean stale;
        Entry(R data, boolean stale) { this.data = data; this.stale = stale; }
    }
}
