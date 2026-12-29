-- KEYS: stock, buyer set, orders stream, activity hash. ARGV: voucherId, userId, orderId.
local function kind(key) return redis.call('TYPE', key).ok end
local stockType = kind(KEYS[1])
if stockType == 'none' then return 3 end
if stockType ~= 'string' then return 4 end
local raw = redis.call('GET', KEYS[1])
local stock = tonumber(raw)
if not stock or not (raw == '0' or string.match(raw, '^[1-9]%d*$')) or stock > 2147483647 then return 4 end

if kind(KEYS[4]) ~= 'hash' then return 5 end
local window = redis.call('HMGET', KEYS[4], 'beginEpoch', 'endEpoch')
local function epoch(rawEpoch)
    if not rawEpoch or not string.match(rawEpoch, '^[1-9]%d*$') or string.len(rawEpoch) > 12 then return nil end
    return tonumber(rawEpoch)
end
local starts, ends = epoch(window[1]), epoch(window[2])
if not starts or not ends or starts >= ends then return 5 end
local v2 = ARGV[4] == '2'
local v1 = ARGV[4] == '1' or v2
if v2 then
    for i=7,8 do local t=kind(KEYS[i]); if t~='none' and t~='hash' then return 8 end end
    if redis.call('HEXISTS',KEYS[8],ARGV[3])==1 then return 8 end
end
local version = nil
if v1 then
    version = redis.call('HGET', KEYS[4], 'version')
    if not version or not string.match(version, '^[1-9]%d*$') then return 5 end
    if kind(KEYS[6]) ~= 'none' then return 8 end
end
local now = tonumber(redis.call('TIME')[1])
if now < starts then return 6 end
if now >= ends then return 7 end

if kind(KEYS[5]) ~= 'none' then return 8 end
local buyerType = kind(KEYS[2])
if (buyerType ~= 'none' and buyerType ~= 'set') or kind(KEYS[3]) ~= 'stream' then return 8 end
if redis.call('SISMEMBER', KEYS[2], ARGV[2]) == 1 then return 2 end
if v2 and redis.call('HEXISTS',KEYS[7],ARGV[2])==1 then return 8 end
if stock == 0 then return 1 end

-- Restore only the writes made by this call if a later command fails before enqueue.
-- This is not asynchronous order compensation.
redis.call('DECR', KEYS[1])
local marked = redis.pcall('SADD', KEYS[2], ARGV[2])
if type(marked) == 'table' and marked.err then
    redis.call('INCR', KEYS[1])
    return 9
end
local evidence = redis.pcall('SET', KEYS[5], ARGV[1] .. ':ACCEPTED', 'NX', 'EX', 604800)
if not evidence or (type(evidence) == 'table' and evidence.err) then
    redis.call('SREM', KEYS[2], ARGV[2])
    redis.call('INCR', KEYS[1])
    return 9
end
local enqueued
if v1 then
    local receipt = redis.pcall('SET', KEYS[6], ARGV[2] .. ':' .. ARGV[1] .. ':' .. version .. ':RESERVED', 'NX')
    if not receipt or (type(receipt) == 'table' and receipt.err) then
        redis.call('DEL', KEYS[5]); redis.call('SREM', KEYS[2], ARGV[2]); redis.call('INCR', KEYS[1]); return 9
    end
    if v2 then
        local owner=redis.pcall('HSET',KEYS[7],ARGV[2],ARGV[3])
        local index=redis.pcall('HSET',KEYS[8],ARGV[3],ARGV[2] .. ':' .. version .. ':RESERVED')
        if (type(owner)=='table' and owner.err) or (type(index)=='table' and index.err) then enqueued={err='reservation index failed'} end
    end
    if not enqueued then
        enqueued = redis.pcall('XADD', KEYS[3], '*', 'schemaVersion', ARGV[4], 'userId', ARGV[2], 'activityId', ARGV[1], 'id', ARGV[3], 'activityVersion', version)
    end
else
    enqueued = redis.pcall('XADD', KEYS[3], '*', 'userId', ARGV[2], 'voucherId', ARGV[1], 'id', ARGV[3])
end
if type(enqueued) == 'table' and enqueued.err then
    if v2 then redis.call('HDEL',KEYS[7],ARGV[2]); redis.call('HDEL',KEYS[8],ARGV[3]) end
    if v1 then redis.call('DEL', KEYS[6]) end
    redis.call('DEL', KEYS[5])
    redis.call('SREM', KEYS[2], ARGV[2])
    redis.call('INCR', KEYS[1])
    return 9
end
return 0
