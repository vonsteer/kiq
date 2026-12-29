local max, windowMs = tonumber(ARGV[1]), ARGV[2]
local used = redis.call('INCR', KEYS[1])
if used == 1 then
  redis.call('PEXPIRE', KEYS[1], windowMs)
end
if used <= max then
  return 0
end
return math.max(redis.call('PTTL', KEYS[1]), 1)
