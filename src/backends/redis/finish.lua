local id, token, state, finishedAt, expiresAt, keepCount, field, value, child = unpack(ARGV)
local key = jobKey(id)
local from = child and 'delayed' or 'active'

local function waitingMember()
  local job = redis.call('HMGET', key, 'state', 'member')
  return job[1] == 'delayed' and redis.call('HGET', childrenKey(id), child) == '' and job[2]
end

local member = child and waitingMember() or not child and heldMember(id, token)
if not member then
  return 0
end
releaseDedupe({ id = id })

local function keepNewest(count)
  local finished = base .. 'finished:' .. state
  local surplus = math.min(redis.call('ZCARD', finished) - count, BATCH)
  if surplus <= 0 then
    return
  end
  for _, old in ipairs(redis.call('ZRANGE', finished, 0, surplus - 1)) do
    if redis.call('HGET', jobKey(idOf(old)), 'member') == old then
      deleteJob(idOf(old))
    end
    leave(state, old)
  end
end

local keepMs = tonumber(expiresAt) - tonumber(finishedAt)
if keepMs <= 0 then
  leave(from, member)
  deleteJob(id)
  return 1
end

move(member, from, state, expiresAt)
redis.call('ZADD', base .. 'finished:' .. state, finishedAt, member)
redis.call('HDEL', key, 'token')
redis.call('HSET', key, 'finishedAt', finishedAt, 'expiresAt', expiresAt, field, value)
for _, expiring in ipairs({ key, childrenKey(id) }) do
  redis.call('PEXPIRE', expiring, string.format('%.0f', keepMs + CLOCK_SKEW_MS))
end
if keepCount ~= '' and pruneExpired(state, finishedAt) < BATCH then
  keepNewest(tonumber(keepCount))
end
return 1
