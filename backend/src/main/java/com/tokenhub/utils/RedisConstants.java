package com.tokenhub.utils;

public class RedisConstants {
    public static final String LOGIN_CODE_KEY = "login:code:";
    public static final Long LOGIN_CODE_TTL = 2L;
    /** 发送冷却：同一手机号 60 秒内只能发一次（T1） */
    public static final String LOGIN_CODE_COOLDOWN_KEY = "login:code:cd:";
    public static final Long LOGIN_CODE_COOLDOWN = 60L;
    /** 校验失败计数：防止 6 位码被慢速穷举（T1） */
    public static final String LOGIN_CODE_FAIL_KEY = "login:code:fail:";
    public static final Long LOGIN_CODE_MAX_ATTEMPTS = 5L;
    /** 失败计数 TTL 要比验证码 TTL 长，否则计数先过期就白记了 */
    public static final Long LOGIN_CODE_FAIL_TTL = 10L;
    public static final String LOGIN_USER_KEY = "login:token:";
    public static final Long LOGIN_USER_TTL = 36000L;

    public static final Long CACHE_NULL_TTL = 2L;

    public static final Long CACHE_SHOP_TTL = 30L;
    public static final String CACHE_SHOP_KEY = "cache:shop:";
    public static final String CACHE_SHOP_TYPE_KEY = "cache:shop:";

    public static final String LOCK_SHOP_KEY = "lock:shop:";
    public static final Long LOCK_SHOP_TTL = 10L;

    public static final String SECKILL_STOCK_KEY = "seckill:stock:";
    public static final String SECKILL_ORDER_KEY = "seckill:order:";
    public static final String SECKILL_ACTIVITY_KEY = "seckill:activity:";
    public static final String TOKEN_STREAM_V2 = "stream.token.orders.v2";
    public static String ownersKey(long id) { return "token:owners:v2:" + id; }
    public static String reservationsKey(long id) { return "token:reservations:v2:" + id; }
    public static final String TOKEN_STREAM = "stream.token.orders.v1";
    public static String tokenStateKey(String user, String order) { return "token:state:v1:" + user + ":" + order; }
    public static String tokenReceiptKey(String order) { return "token:reservation:v1:" + order; }
    public static String tokenStockKey(long id) { return "token:stock:v1:" + id; }
    public static String tokenActivityKey(long id) { return "token:activity:v1:" + id; }
    public static String tokenBuyersKey(long id) { return "token:buyers:v1:" + id; }
    public static String orderStateKey(String user, String order) { return "order:state:" + user + ":" + order; }
    public static final String BLOG_LIKED_KEY = "blog:liked:";
    public static final String FEED_KEY = "feed:";
    public static final String SHOP_GEO_KEY = "shop:geo:";
    public static final String USER_SIGN_KEY = "sign:";
}
