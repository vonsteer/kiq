local now, leaseUntil, max, token = unpack(ARGV)

local function promoteDueJobs()
  for _, member in ipairs(dueMembers('delayed', now)) do
    move(member, 'delayed', 'waiting', priorityOf(member))
  end
end

local function byClaimOrder(a, b)
  if a.priority ~= b.priority then
    return a.priority < b.priority
  end
  return a.member < b.member
end

local function findClaimable()
  local found = {}
  for _, member in ipairs(dueMembers('active', now)) do
    table.insert(found, { member = member, priority = priorityOf(member), state = 'active' })
  end
  local waiting =
    redis.call('ZRANGEBYSCORE', base .. 'waiting', '-inf', '+inf', 'WITHSCORES', 'LIMIT', 0, max)
  for i = 1, #waiting, 2 do
    table.insert(found, { member = waiting[i], priority = tonumber(waiting[i + 1]), state = 'waiting' })
  end
  table.sort(found, byClaimOrder)
  return found
end

local function claim(job)
  if not move(job.member, job.state, 'active', leaseUntil) then
    return nil
  end
  local id = idOf(job.member)
  local key = jobKey(id)
  local stalled = job.state == 'active' and 1 or 0
  redis.call('HSET', key, 'token', token, 'startedAt', now)
  redis.pcall('HINCRBY', key, 'attemptsMade', 1)
  redis.pcall('HINCRBY', key, 'stalledCount', stalled)
  return { id, stalled, redis.call('HGETALL', key) }
end

pruneExpired('completed', now)
pruneExpired('failed', now)
promoteDueJobs()

local claimed = {}
for i, job in ipairs(findClaimable()) do
  if i > tonumber(max) then
    break
  end
  table.insert(claimed, claim(job))
end
return claimed
