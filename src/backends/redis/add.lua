local id, body, runAt, createdAt, priority, now, channel = unpack(ARGV)
local key = jobKey(id)

if isExpired(key, now) then
  local old = redis.call('HMGET', key, 'state', 'member')
  leave(old[1], old[2])
  redis.call('DEL', key)
end
if redis.call('EXISTS', key) == 1 then
  return 0
end

local sequence = redis.call('INCR', base .. 'sequence')
local member = memberOf({ runAt = runAt, createdAt = createdAt, sequence = sequence, id = id })
local isDelayed = tonumber(runAt) > tonumber(now)
local state = isDelayed and 'delayed' or 'waiting'

redis.call('HSET', key, 'job', body, 'state', state, 'member', member, 'priority', priority)
redis.call('HSET', key, 'runAt', runAt, 'attemptsMade', 0, 'stalledCount', 0)
enter(state, member, isDelayed and runAt or priority)
wake(channel)
return 1
