if redis.call('EXISTS', KEYS[1], KEYS[2], KEYS[3]) ~= 0 then return 0 end
redis.call('HSET', KEYS[2], 'beginEpoch', ARGV[2], 'endEpoch', ARGV[3], 'version', ARGV[4])
local result = redis.pcall('SET', KEYS[1], ARGV[1])
if type(result) == 'table' and result.err then
    redis.call('DEL', KEYS[2])
    return redis.error_reply(result.err)
end
return 1
