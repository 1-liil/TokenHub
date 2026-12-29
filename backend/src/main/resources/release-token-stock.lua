-- stock, activity, legacy buyer set, v2 owners, v2 receipts, order receipt.
-- ARGV: user, order, activity, version, initial stock, mode.
--
-- mode (ARGV[6], optional):
--   'FULL'        (default) — build failed, nobody bought: also drop the buyer
--                             from the legacy set so the user may try again.
--   'KEEP_BUYER'            — order was closed after timeout: keep the buyer flag,
--                             because uq_user_activity still holds a row for this
--                             user+activity. Releasing the flag would let the user
--                             pass Lua again, fail at create() with
--                             ALREADY_PURCHASED, and bounce one more unit through
--                             the compensation loop for nothing.
--                             It also keeps the SISMEMBER check below valid.
local function kind(k) return redis.call('TYPE',k).ok end
local mode=ARGV[6] or 'FULL'
local identity=ARGV[1]..':'..ARGV[3]..':'..ARGV[4]..':'
if kind(KEYS[6])~='string' then return 0 end
local receipt=redis.call('GET',KEYS[6])
if receipt==identity..'RELEASED' then return 2 end
if receipt~=identity..'RESERVED' or kind(KEYS[1])~='string' or kind(KEYS[2])~='hash' or
    kind(KEYS[3])~='set' or kind(KEYS[4])~='hash' or kind(KEYS[5])~='hash' then return 0 end
local stock=redis.call('GET',KEYS[1]); local n=tonumber(stock)
if not n or not (stock=='0' or string.match(stock,'^[1-9]%d*$')) or n>=tonumber(ARGV[5]) then return 0 end
if redis.call('HGET',KEYS[2],'version')~=ARGV[4] or redis.call('HGET',KEYS[4],ARGV[1])~=ARGV[2] or
    redis.call('HGET',KEYS[5],ARGV[2])~=ARGV[1]..':'..ARGV[4]..':RESERVED' or
    redis.call('SISMEMBER',KEYS[3],ARGV[1])~=1 then return 0 end
-- Update existing keys; there are no unvalidated type transitions below.
redis.call('SET',KEYS[6],identity..'RELEASED')
redis.call('HSET',KEYS[5],ARGV[2],ARGV[1]..':'..ARGV[4]..':RELEASED')
redis.call('HDEL',KEYS[4],ARGV[1])
if mode~='KEEP_BUYER' then redis.call('SREM',KEYS[3],ARGV[1]) end
redis.call('INCR',KEYS[1])
return 1
