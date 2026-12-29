-- 校验登录验证码：读码 + 比对 + 删除 + 累计失败次数，必须一次做完。
--
-- KEYS[1] = login:code:{phone}        验证码
-- KEYS[2] = login:code:fail:{phone}   校验失败计数
-- ARGV[1] = 用户输入的 code
-- ARGV[2] = 允许的最大失败次数
-- ARGV[3] = 失败计数的 TTL（秒）
--
-- 返回：0 通过（码已删除，不可重放）
--       1 码不存在或已过期
--       2 不匹配（失败次数 +1，仍可再试）
--       3 失败次数用尽（码已删除，必须重新发送）
--
-- 这是 T1 的核心。改之前是：
--   Object cacheCode = redis.get(key);          // 读
--   if (!cacheCode.equals(code)) return fail(); // 比对
--   ... 建用户 / 发 token ...                    // 中间做了一堆事
--   （没有删除）
-- 问题有两个：
--   1. 校验通过后**码还在**，TTL 内可以无限次用同一个码登录（重放）。
--      攻击者只要拿到一条短信（比如自己的手机转发、或者日志泄露），
--      2 分钟内可以反复登录，甚至换设备登录。
--   2. 读和删是两次 Redis 调用，天然可以被并发穿插。
--      两个请求同时读到同一个码、同时通过校验、同时往下走 —— 就是两套 token。
--
-- 现在把"判重放"交给 DEL 的返回值语义：谁 DEL 成功谁才算消费成功。
-- 但 DEL 的返回值在 Lua 里读不到"被谁删的"，所以这里改成"先判断存在、再删"，
-- 并且整个判断+删除在同一段脚本内，中间插不进任何命令，等价于一次 CAS。
--
-- 注意一个细节：失败次数用尽时**把码也删掉**。
-- 否则攻击者可以慢慢试：每次试 5 次、等计数过期、再试 5 次，靠时间把 6 位码穷举穿。
-- 删码之后想再试必须重新发短信，而发短信受 60 秒冷却和（将来的）每日上限约束。

local raw = redis.call('GET', KEYS[1])
if not raw then
    return 1
end

local max = tonumber(ARGV[2])
local fails = tonumber(redis.call('GET', KEYS[2]) or '0')
if fails >= max then
    redis.call('DEL', KEYS[1])
    return 3
end

if raw ~= ARGV[1] then
    local n = redis.call('INCR', KEYS[2])
    if n == 1 then
        -- 第一次失败才设过期，避免每次失败都刷新 TTL 导致计数永不过期
        redis.call('EXPIRE', KEYS[2], tonumber(ARGV[3]))
    end
    if n >= max then
        redis.call('DEL', KEYS[1])
        return 3
    end
    return 2
end

redis.call('DEL', KEYS[1])
redis.call('DEL', KEYS[2])
return 0
