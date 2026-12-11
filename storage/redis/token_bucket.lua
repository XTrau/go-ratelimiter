---@diagnostic disable: undefined-global, param-type-mismatch
-- KEYS[1]: key (e.g., "rate_limit:user:123")
-- ARGV[1]: capacity
-- ARGV[2]: refill_rate (tokens added per second)
-- ARGV[3]: cost (usually 1)

local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])

-- Get current Redis server time in seconds (with microsecond precision)
local time = redis.call('TIME')
local now = tonumber(time[1]) + (tonumber(time[2]) / 1000000)

-- Fetch existing state
local bucket = redis.call('HMGET', key, 'tokens', 'last_refill')
local tokens = tonumber(bucket[1])
local last_refill = tonumber(bucket[2])

-- Initialize bucket if it doesn't exist
if not tokens or not last_refill then
    tokens = capacity
    last_refill = now
end

-- Refill tokens based on elapsed time
local elapsed = math.max(0, now - last_refill)
tokens = math.min(capacity, tokens + (elapsed * refill_rate))

local allowed = 0
if tokens >= cost then
    tokens = tokens - cost
    allowed = 1
end

-- Save updated state and set TTL so idle keys expire automatically
local ttl = math.ceil((capacity / refill_rate) * 2)
redis.call('HMSET', key, 'tokens', tokens, 'last_refill', now)
redis.call('EXPIRE', key, ttl)

-- Return {allowed (1 or 0), remaining_tokens}
return {allowed, math.floor(tokens)}
