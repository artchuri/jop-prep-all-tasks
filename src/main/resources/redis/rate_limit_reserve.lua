local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])

local curr = tonumber(redis.call('GET', KEYS[1]) or '0') + 1
if curr == 1 then
    redis.call('SET', KEYS[1], curr, 'PX', window * 2 + 1000)
else
    redis.call('INCR', KEYS[1])
end

local prev = tonumber(redis.call('GET', KEYS[2]) or '0')
local elapsed = now % window
local weight = 1 - elapsed / window
local used = prev * weight + curr

if used <= limit then
    return {'1', '0', tostring(math.floor(used * 100))}
end

redis.call('DECR', KEYS[1])

-- Find the first whole second at which the restored snapshot would admit a
-- request. Keep the limit fixed at the value used for this rejected request.
local current = curr - 1
local function fits(seconds)
    local at = elapsed + seconds * 1000
    local projected
    if at < window then
        projected = current + 1 + prev * (1 - at / window)
    elseif at < 2 * window then
        projected = current * (1 - (at - window) / window) + 1
    else
        projected = 1
    end
    return projected <= limit
end

local low = 1
local high = math.ceil((2 * window - elapsed) / 1000)
while low < high do
    local middle = math.floor((low + high) / 2)
    if fits(middle) then
        high = middle
    else
        low = middle + 1
    end
end
return {'0', tostring(low * 1000), tostring(math.floor((used - 1) * 100))}

