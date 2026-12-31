local id, now, channel, afterChildren, untilChildren = unpack(ARGV)
local key = jobKey(id)
local job = redis.call('HMGET', key, 'state', 'member', 'runAt', 'waitsFor')
local state, member, runAt, waitsFor = unpack(job)
if not state or state == 'active' or state == 'completed' or isExpired(key, now) then
  return 0
end
if runAt == untilChildren then
  if tonumber(waitsFor) > 0 then
    return 0
  end
elseif afterChildren == '1' then
  return 0
end

local nextMember = pad(now) .. ':' .. withoutRunAt(member)
leave(state, member)
if state == 'failed' then
  redis.call('HSET', key, 'attemptsMade', 0, 'stalledCount', 0)
  redis.call('HDEL', key, 'finishedAt', 'expiresAt', 'error')
  redis.call('PERSIST', key)
  redis.call('PERSIST', childrenKey(id))
  local dedupe = redis.call('HMGET', key, 'dedupe', 'dedupeMs')
  if dedupe[1] and not dedupe[2] then
    redis.call('SET', dedupeKey(dedupe[1]), id, 'NX')
  end
end
redis.call('HSET', key, 'state', 'waiting', 'member', nextMember, 'runAt', now)
enter('waiting', nextMember, priorityOf(nextMember))
wake(channel)
return 1
