local id, body, runAt, createdAt, priority, now, channel, children, dedupeId, dedupeMs = unpack(ARGV)
local key = jobKey(id)

local function holderOf(held)
  local holder = redis.call('GET', held)
  if not holder or redis.call('PTTL', held) >= 0 then
    return holder
  end
  local job = redis.call('HMGET', jobKey(holder), 'dedupe', 'state')
  local isFinished = job[2] == 'completed' or job[2] == 'failed'
  return job[1] == dedupeId and not isFinished and holder
end

if isExpired(key, now) then
  local old = redis.call('HMGET', key, 'state', 'member')
  leave(old[1], old[2])
  deleteJob(id)
end
if redis.call('EXISTS', key) == 1 then
  return { 0, id }
end

if dedupeId then
  local held = dedupeKey(dedupeId)
  local holder = holderOf(held)
  if holder then
    return { 0, holder }
  end
  if dedupeMs then
    redis.call('SET', held, id, 'PX', dedupeMs)
    redis.call('HSET', key, 'dedupeMs', dedupeMs)
  else
    redis.call('SET', held, id)
  end
  redis.call('HSET', key, 'dedupe', dedupeId)
end

local sequence = redis.call('INCR', base .. 'sequence')
local member = memberOf({ runAt = runAt, createdAt = createdAt, sequence = sequence, id = id })
local isDelayed = tonumber(runAt) > tonumber(now)
local state = isDelayed and 'delayed' or 'waiting'

redis.call('HSET', key, 'job', body, 'state', state, 'member', member, 'priority', priority)
redis.call('HSET', key, 'runAt', runAt, 'attemptsMade', 0, 'stalledCount', 0)
if children ~= '' then
  local names = cjson.decode(children)
  redis.call('HSET', key, 'waitsFor', #names)
  for _, child in ipairs(names) do
    redis.call('HSET', childrenKey(id), child, '')
  end
end
enter(state, member, isDelayed and runAt or priority)
wake(channel)
return { 1, id }
