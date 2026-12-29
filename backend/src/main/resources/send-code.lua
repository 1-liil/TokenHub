-- 发送登录验证码：冷却判定 + 存码 + 记冷却，三步必须原子。
--
-- KEYS[1] = login:code:{phone}        验证码
-- KEYS[2] = login:code:cd:{phone}     发送冷却标记
-- KEYS[3] = login:code:fail:{phone}   校验失败计数（发新码即重置）
-- ARGV[1] = code
-- ARGV[2] = 验证码 TTL（秒）
-- ARGV[3] = 冷却 TTL（秒，60）
--
-- 返回：0 已发送 / 1 冷却中，拒绝发送
--
-- 为什么不用 Java 里 "hasKey 判断 + set"：
--   两步之间可以插进第二个请求，两个请求都看到"没有冷却"，都发出去了。
--   40 秒内两条短信 = 一次真实的短信轰炸费用，也是短信接口被刷的入口。
--
-- 为什么把 fail 计数一起清掉：
--   发新码等于给了用户一组"全新的 5 次机会"，旧码的失败次数不该继续压着他。
--   清零动作必须在同一脚本内完成，否则"清了码没清计数"会让新码一上来就被锁。

if redis.call('EXISTS', KEYS[2]) == 1 then
    return 1
end

redis.call('SET', KEYS[1], ARGV[1], 'EX', tonumber(ARGV[2]))
redis.call('SET', KEYS[2], '1', 'EX', tonumber(ARGV[3]))
redis.call('DEL', KEYS[3])

return 0
