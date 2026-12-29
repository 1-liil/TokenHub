package com.tokenhub.service.impl;

import com.tokenhub.dto.Result;
import com.tokenhub.utils.CacheClient;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.GeneratedKeyHolder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.TimeUnit;

import static com.tokenhub.utils.RedisConstants.*;

@Service
public class TokenCatalogService {
    private static final String MODEL = "select m.id,m.name,m.model_key as modelKey,m.purpose,p.id as providerId,p.name as providerName,p.code as providerCode, "
            + "(select count(*) from token_package k where k.model_id=m.id and k.status='ON_SALE') as packageCount ";
    private static final String MODELS = " from model_service m join model_provider p on p.id=m.provider_id "
            + "where m.status='ON_SALE' and p.status='ACTIVE' ";
    private static final String PKG = "select k.id,k.sku,k.name,k.price_cents as priceCents,k.token_count as tokenCount,m.id as modelId,m.model_key as modelKey "
            + "from token_package k join model_service m on m.id=k.model_id join model_provider p on p.id=m.provider_id "
            + "where k.status='ON_SALE' and m.status='ON_SALE' and p.status='ACTIVE' ";
    private static final String ACTIVITY_COLUMNS = "select a.id,a.title,a.package_id as packageId,k.model_id as modelId,a.price_cents as priceCents,"
            + "a.snapshot_package_name as packageName,a.snapshot_token_count as tokenCount,a.snapshot_model_key as modelKey,"
            + "a.begin_epoch as beginEpoch,a.end_epoch as endEpoch,a.version,a.status,a.initial_stock as initialStock,a.stock as dbStock ";
    private static final String ACTIVITY_FROM = " from seckill_activity a join token_package k on k.id=a.package_id "
            + "join model_service m on m.id=k.model_id join model_provider p on p.id=m.provider_id ";
    /** 面向用户的可见活动：仅已发布，且套餐/模型/供应商均在上架状态 */
    private static final String ACTIVITIES = ACTIVITY_COLUMNS + ACTIVITY_FROM
            + "where a.status='PUBLISHED' and k.status='ON_SALE' and m.status='ON_SALE' and p.status='ACTIVE' ";
    /** 详情页可见：已发布或已下架，套餐/模型下架后仍需能展示“已下架”而不是 404 */
    private static final String ACTIVITY_DETAIL = ACTIVITY_COLUMNS + ACTIVITY_FROM + "where a.status in ('PUBLISHED','CLOSED') ";
    /** 管理端可见：不限状态，套餐失效也要能看到，用左连接避免整行丢失 */
    private static final String ADMIN_ACTIVITIES = "select a.id,a.title,a.package_id as packageId,k.model_id as modelId,a.price_cents as priceCents,"
            + "coalesce(a.snapshot_package_name,k.name) as packageName,a.snapshot_token_count as tokenCount,"
            + "coalesce(a.snapshot_model_key,m.model_key) as modelKey,"
            + "a.begin_epoch as beginEpoch,a.end_epoch as endEpoch,a.version,a.status,a.initial_stock as initialStock,a.stock as dbStock,"
            + "(select count(*) from token_order o where o.activity_id=a.id) as orderCount "
            + "from seckill_activity a left join token_package k on k.id=a.package_id "
            + "left join model_service m on m.id=k.model_id ";
    /** 管理员列表上限，防止误查全表 */
    private static final int ADMIN_PAGE_LIMIT = 200;
    private static final DefaultRedisScript<Long> PUBLISH = new DefaultRedisScript<>();
    static { PUBLISH.setLocation(new ClassPathResource("publish-token-activity.lua")); PUBLISH.setResultType(Long.class); }
    private final JdbcTemplate db;
    private final StringRedisTemplate redis;
    private final CacheClient cache;
    @org.springframework.beans.factory.annotation.Value("${tokenhub.orders.domain-v06:false}")
    private boolean v06;

    public TokenCatalogService(JdbcTemplate db, StringRedisTemplate redis, CacheClient cache) {
        this.db = db; this.redis = redis; this.cache = cache;
    }
    public Object providers() { return db.queryForList("select id,code,name from model_provider where status='ACTIVE' order by id"); }
    public Object models(String query, Long provider, int page, int size) {
        if (page < 1 || page > 10000 || size < 1 || size > 100 || query.length() > 100 || (provider != null && provider <= 0))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid model query");
        List<Object> params = new ArrayList<>();
        String where = MODELS;
        if (provider != null) { where += " and m.provider_id=?"; params.add(provider); }
        if (!query.trim().isEmpty()) {
            where += " and (locate(?,m.name)>0 or locate(?,m.model_key)>0 or locate(?,m.purpose)>0)";
            params.add(query.trim()); params.add(query.trim()); params.add(query.trim());
        }
        Long total = db.queryForObject("select count(*) " + where, Long.class, params.toArray());
        params.add(size); params.add((page-1) * size);
        Map<String,Object> data = new LinkedHashMap<>();
        data.put("items", db.queryForList(MODEL + where + " order by m.id limit ? offset ?", params.toArray()));
        data.put("total", total); data.put("page", page); data.put("size", size); return data;
    }
    @SuppressWarnings({"unchecked", "rawtypes"})
    public Object model(long id) {
        return require(cache.queryWithLogicalExpire("cache:token:model:v1:", id, Map.class,
                value -> first(db.queryForList(MODEL + MODELS + " and m.id=?", value)), 1L, TimeUnit.MINUTES));
    }
    public Object packages(long model) { return db.queryForList(PKG + " and m.id=? order by k.id", model); }
    public Object pack(long id) { return require(first(db.queryForList(PKG + " and k.id=?", id))); }
    public List<Map<String,Object>> activities(Long model) {
        long now = Instant.now().getEpochSecond(), serverNow = System.currentTimeMillis();
        List<Map<String,Object>> rows = model == null ? db.queryForList(ACTIVITIES + " order by a.begin_epoch desc,a.id desc limit 100")
                : db.queryForList(ACTIVITIES + " and m.id=? order by a.begin_epoch desc,a.id desc limit 100", model);
        return decorateAll(rows, now, serverNow);
    }
    public Object activity(long id) {
        long now = Instant.now().getEpochSecond(), serverNow = System.currentTimeMillis();
        return activityStock(require(first(db.queryForList(ACTIVITY_DETAIL + " and a.id=?", id))), now, serverNow);
    }
    /** 管理端活动列表：包含草稿、已发布、已下架，附带订单数用于确认库存不可随意重置 */
    public List<Map<String,Object>> adminActivities() {
        long now = Instant.now().getEpochSecond(), serverNow = System.currentTimeMillis();
        List<Map<String,Object>> rows = db.queryForList(ADMIN_ACTIVITIES + " order by a.id desc limit " + ADMIN_PAGE_LIMIT);
        return decorateAll(rows, now, serverNow);
    }
    public boolean salable(long id) { return first(db.queryForList(ACTIVITIES + " and a.id=?", id)) != null; }
    /** 活动在数据库中的状态；不存在返回 null。仅用于抢购失败时的精确提示。 */
    public String status(long id) {
        List<String> rows = db.queryForList("select status from seckill_activity where id=?", String.class, id);
        return rows.isEmpty() ? null : rows.get(0);
    }

    /**
     * 活动状态唯一裁决入口（后端为准）。
     * 判定顺序与 seckill.lua、前端 TokenHubUtil.activityState 完全一致：
     * 已下架 -> 草稿 -> 未配置 -> 未开始 -> 已结束 -> 已售罄 -> 抢购中。
     * state 与前端共用同一套小写词汇，避免两套枚举互相翻译出错。
     */
    static String stateOf(String status, long beginEpoch, long endEpoch, Integer stock, long nowEpoch) {
        if ("CLOSED".equals(status)) return "offline";
        if (!"PUBLISHED".equals(status)) return "draft";
        if (stock == null) return "unconfigured";
        if (nowEpoch < beginEpoch) return "pending";
        if (nowEpoch >= endEpoch) return "ended";
        return stock > 0 ? "running" : "soldout";
    }

    private static final byte[] FIELD_VERSION = "version".getBytes(StandardCharsets.UTF_8);

    /**
     * 一次 pipeline 取回整页活动的 version 与 stock，再在内存里逐行装饰。
     *
     * <h3>为什么不是两阶段</h3>
     * 判断标准只有一个：后一条命令的 **Key** 是否依赖前一条的 **值**。
     * {@code token:stock:v1:<id>} 的 key 只由活动 id 决定，与 version 无关；
     * version 只决定"客户端采不采信这个 stock"。所以命令可以一次发完，
     * 版本校验放到内存里做——这就是单阶段，不是两阶段。
     *
     * <h3>往返次数</h3>
     * 改造前：每行 1 次 HGET + 1 次 GET，100 行 = 最多 200 次串行往返。
     * 改造后：200 条命令、**1 次往返**（limit 100 使单次管道固定为 200 条命令，
     * 不需要分片）。
     *
     * <h3>Pipeline 不提供原子性</h3>
     * 它只是把命令打包发送，Redis 仍逐条执行，中途可能插入其他客户端的写。
     * 因此 version 与 stock 可能来自相邻的两个瞬间——**改造前也是两次独立调用，
     * 同样不原子**，这一点没有被引入也没有被消除。库存的最终正确性由秒杀 Lua
     * （DECR 与 SISMEMBER 同脚本）保证，这里展示的是可容忍毫秒级偏差的读数。
     *
     * <h3>顺序如何保证</h3>
     * executePipelined 按**命令提交顺序**返回结果，第 i 行对应下标 2i（version）
     * 和 2i+1（stock）。这个下标关系是本方法唯一的脆弱点，所以有专门的
     * 行映射测试（verify 场景）：给每行写入唯一库存值，一旦错位立刻能指出是哪一行。
     */
    @SuppressWarnings("unchecked")
    private List<Map<String,Object>> decorateAll(List<Map<String,Object>> rows, long nowEpoch, long serverNow) {
        if (rows.isEmpty()) {
            return rows;
        }
        List<Object> results;
        try {
            results = redis.executePipelined((RedisCallback<Object>) connection -> {
                for (Map<String,Object> row : rows) {
                    long id = num(row, "id");
                    connection.hashCommands().hGet(bytes(tokenActivityKey(id)), FIELD_VERSION);
                    connection.stringCommands().get(bytes(tokenStockKey(id)));
                }
                return null;
            });
        } catch (RuntimeException e) {
            // Redis 不可用：保持原有语义——stock 全为 null，列表照常返回，
            // 由前端显示"未配置"，而不是让整个列表 500。
            results = null;
        }
        for (int i = 0; i < rows.size(); i++) {
            Map<String,Object> row = rows.get(i);
            String stock = null;
            if (results != null && results.size() >= i * 2 + 2) {
                String storedVersion = text(results.get(i * 2));
                if (Long.toString(num(row, "version")).equals(storedVersion)) {
                    stock = text(results.get(i * 2 + 1));
                }
            }
            decorate(row, stock, nowEpoch, serverNow);
        }
        return rows;
    }

    private static byte[] bytes(String key) {
        return key.getBytes(StandardCharsets.UTF_8);
    }

    private static String text(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof byte[]) {
            return new String((byte[]) value, StandardCharsets.UTF_8);
        }
        return value.toString();
    }

    /** 把 stock 与派生字段写进一行；stock 的合法性校验与改造前完全一致。 */
    private Map<String,Object> decorate(Map<String,Object> row, String stock, long nowEpoch, long serverNow) {
        if (stock != null && stock.matches("0|[1-9][0-9]{0,9}") && Long.parseLong(stock) <= Integer.MAX_VALUE) {
            row.put("stock", Integer.valueOf(stock));
        } else {
            row.put("stock", null);
        }
        row.put("activityConfigured", row.get("stock") != null);
        row.put("beginTime", Instant.ofEpochSecond(num(row,"beginEpoch")).toString());
        row.put("endTime", Instant.ofEpochSecond(num(row,"endEpoch")).toString());
        row.put("state", stateOf((String) row.get("status"), num(row,"beginEpoch"), num(row,"endEpoch"),
                (Integer) row.get("stock"), nowEpoch));
        // 服务端毫秒时间戳，供前端校正浏览器时钟偏差；同一响应内所有行取值相同
        row.put("serverNow", serverNow);
        return row;
    }

    private Map<String,Object> activityStock(Map<String,Object> row, long nowEpoch, long serverNow) {
        long id = num(row,"id"), version = num(row,"version");
        String stock = null;
        try {
            Object stored = redis.opsForHash().get(tokenActivityKey(id), "version");
            if (Long.toString(version).equals(stored)) stock = redis.opsForValue().get(tokenStockKey(id));
        } catch (RuntimeException ignored) { /* unavailable; Lua remains authoritative */ }
        if (stock != null && stock.matches("0|[1-9][0-9]{0,9}") && Long.parseLong(stock) <= Integer.MAX_VALUE) row.put("stock", Integer.valueOf(stock));
        else row.put("stock", null);
        row.put("activityConfigured", row.get("stock") != null);
        row.put("beginTime", Instant.ofEpochSecond(num(row,"beginEpoch")).toString());
        row.put("endTime", Instant.ofEpochSecond(num(row,"endEpoch")).toString());
        row.put("state", stateOf((String) row.get("status"), num(row,"beginEpoch"), num(row,"endEpoch"),
                (Integer) row.get("stock"), nowEpoch));
        // 服务端毫秒时间戳，供前端校正浏览器时钟偏差；同一响应内所有行取值相同
        row.put("serverNow", serverNow);
        return row;
    }

    /**
     * 下架活动：只把数据库状态置为 CLOSED，不清空、不回写 Redis 库存。
     * 已产生订单的活动库存必须保留，MySQL.stock 与 Redis 库存仍一一对应。
     * 下架后活动不再出现在用户活动列表，抢购入口返回“活动已下架”。
     */
    @Transactional
    public Result offline(long id) {
        Map<String,Object> r = require(first(db.queryForList("select id,status,stock from seckill_activity where id=? for update", id)));
        String status = Objects.toString(r.get("status"), "");
        if ("CLOSED".equals(status)) return Result.ok(); // 幂等：重复下架返回成功
        if (!"PUBLISHED".equals(status)) return Result.fail("活动尚未发布，无需下架");
        if (db.update("update seckill_activity set status='CLOSED' where id=? and status='PUBLISHED'", id) != 1)
            throw new IllegalStateException("Offline update failed: " + id);
        return Result.ok();
    }

    public long create(ActivityDraft in) {
        if (in.packageId == null || in.packageId <= 0 || in.title == null || in.title.trim().isEmpty() || in.title.length() > 150
                || in.priceCents == null || in.priceCents < 0 || in.priceCents > 1000000000L || in.stock == null || in.stock < 1
                || in.beginEpoch == null || in.endEpoch == null || in.beginEpoch < 1 || in.endEpoch <= in.beginEpoch
                || in.endEpoch >= 1000000000000L) throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Invalid activity configuration");
        pack(in.packageId);
        GeneratedKeyHolder keys = new GeneratedKeyHolder();
        db.update(connection -> {
            PreparedStatement s = connection.prepareStatement("insert into seckill_activity(package_id,title,price_cents,initial_stock,stock,begin_epoch,end_epoch) values(?,?,?,?,?,?,?)", Statement.RETURN_GENERATED_KEYS);
            s.setLong(1,in.packageId); s.setString(2,in.title.trim()); s.setLong(3,in.priceCents); s.setInt(4,in.stock); s.setInt(5,in.stock);
            s.setLong(6,in.beginEpoch); s.setLong(7,in.endEpoch); return s;
        }, keys);
        return Objects.requireNonNull(keys.getKey()).longValue();
    }

    @Transactional
    public Result publish(long id) {
        Map<String,Object> r = require(first(db.queryForList("select * from seckill_activity where id=? for update", id)));
        if ("PUBLISHED".equals(r.get("status"))) {
            return Boolean.TRUE.equals(((Map<?,?>) activity(id)).get("activityConfigured"))
                    ? Result.ok() : Result.fail("活动已保存但 Redis 未就绪，请对账后处理，禁止自动回灌");
        }
        if (!"DRAFT".equals(r.get("status")) || num(r,"end_epoch") <= Instant.now().getEpochSecond()) return Result.fail("活动不可发布");
        Map<String,Object> s = require(first(db.queryForList(PKG + " and k.id=?", num(r,"package_id"))));
        Map<String,Object> model = require(first(db.queryForList(MODEL + MODELS + " and m.id=?", num(s,"modelId"))));
        String update="update seckill_activity set status='PUBLISHED',snapshot_package_name=?,snapshot_token_count=?,snapshot_model_key=?,snapshot_provider_code=?";
        List<Object> values=new ArrayList<>(Arrays.asList(s.get("name"),s.get("tokenCount"),model.get("modelKey"),model.get("providerCode")));
        if(v06) { update+=",snapshot_model_id=?"; values.add(s.get("modelId")); }
        values.add(id);
        if (db.update(update+" where id=?",values.toArray()) != 1) throw new IllegalStateException("Publication update failed");
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override public void afterCommit() {
                Long ok = redis.execute(PUBLISH, Arrays.asList(tokenStockKey(id),tokenActivityKey(id),tokenBuyersKey(id)),
                    r.get("initial_stock").toString(),r.get("begin_epoch").toString(),r.get("end_epoch").toString(),r.get("version").toString());
                if (!Long.valueOf(1L).equals(ok)) throw new IllegalStateException("Activity committed but Redis publication requires reconciliation: " + id);
            }
        });
        return Result.ok();
    }
    private static <T> T first(List<T> rows) { return rows.isEmpty() ? null : rows.get(0); }
    private static <T> T require(T value) { if (value == null) throw new ResponseStatusException(HttpStatus.NOT_FOUND,"Not found"); return value; }
    static long num(Map<String,Object> row,String k) { return ((Number)row.get(k)).longValue(); }
    public static class ActivityDraft { public Long packageId, priceCents, beginEpoch, endEpoch; public Integer stock; public String title; }
}
