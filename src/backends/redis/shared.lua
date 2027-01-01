local BATCH = 1000
local CLOCK_SKEW_MS = 60000
local base = KEYS[1]

local function jobKey(id)
  return base .. 'job:' .. id
end

local function childrenKey(id)
  return base .. 'children:' .. id
end

local function deleteJob(id)
  redis.call('DEL', jobKey(id), childrenKey(id))
end

local function pad(number)
  return string.format('%016.0f', number)
end

local function memberOf(job)
  return table.concat({ pad(job.runAt), pad(job.createdAt), pad(job.sequence), job.id }, ':')
end

local function withoutRunAt(member)
  return string.match(member, '^[^:]*:(.*)$')
end

local function idOf(member)
  return string.match(member, '^[^:]*:[^:]*:[^:]*:(.*)$')
end

local function enter(state, member, score)
  redis.call('ZADD', base .. state, score, member)
  redis.call('ZADD', base .. 'age:' .. state, 0, withoutRunAt(member))
end

local function leave(state, member)
  redis.call('ZREM', base .. state, member)
  redis.call('ZREM', base .. 'age:' .. state, withoutRunAt(member))
  if state == 'completed' or state == 'failed' then
    redis.call('ZREM', base .. 'finished:' .. state, member)
  end
end

local function move(member, from, to, score)
  local key = jobKey(idOf(member))
  leave(from, member)
  if redis.call('EXISTS', key) == 0 then
    return false
  end
  redis.call('HSET', key, 'state', to)
  enter(to, member, score)
  return true
end

local function priorityOf(member)
  return tonumber(redis.call('HGET', jobKey(idOf(member)), 'priority')) or 0
end

local function dueMembers(state, now)
  return redis.call('ZRANGEBYSCORE', base .. state, '-inf', now, 'LIMIT', 0, BATCH)
end

local function pruneExpired(state, now)
  local expired = dueMembers(state, now)
  for _, member in ipairs(expired) do
    leave(state, member)
  end
  return #expired
end

local function isExpired(key, now)
  local expiresAt = redis.call('HGET', key, 'expiresAt')
  return expiresAt and tonumber(expiresAt) <= tonumber(now)
end

local function heldMember(id, token)
  local held = redis.call('HMGET', jobKey(id), 'token', 'member')
  return held[1] == token and held[2]
end

local function dedupeKey(dedupeId)
  return base .. 'dedupe:' .. dedupeId
end

local function releaseDedupe(args)
  local job = redis.call('HMGET', jobKey(args.id), 'dedupe', 'dedupeMs')
  if not job[1] or (job[2] and not args.beforeItEnds) then
    return
  end
  local key = dedupeKey(job[1])
  if redis.call('GET', key) == args.id then
    redis.call('DEL', key)
  end
end

local function wake(channel)
  if channel ~= '' then
    redis.pcall('PUBLISH', channel, '')
  end
end
