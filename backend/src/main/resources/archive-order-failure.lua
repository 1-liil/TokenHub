-- Save a single reconciliation record per group/message before acknowledging.
-- If writing the record fails, Redis propagates the error and the message stays pending.
local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if #pending == 0 then return 0 end
local stamp = redis.call('TIME')
local record = {state='NEEDS_RECONCILIATION', reason=ARGV[3], attempts=tonumber(ARGV[4]),
    orderId=ARGV[5], userId=ARGV[6], recordedAt=stamp[1]}
if ARGV[9] == '1' or ARGV[9] == '2' then
    record.activityId=ARGV[7]; record.activityVersion=ARGV[8]; record.schemaVersion=tonumber(ARGV[9])
else record.voucherId=ARGV[7] end
local body = cjson.encode(record)
redis.call('HSETNX', KEYS[2], ARGV[2], body)
-- Project a public failure only when the message matches an actual accepted reservation.
if ARGV[3] ~= 'INVALID_MESSAGE' and ARGV[3] ~= 'RESERVATION_MISMATCH' and redis.call('TYPE', KEYS[3]).ok == 'string' and redis.call('GET', KEYS[3]) == ARGV[7] .. ':ACCEPTED' then
    redis.call('SET', KEYS[3], ARGV[7] .. ':FAILED:' .. ARGV[3], 'EX', 604800)
end
return redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
