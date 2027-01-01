local id, token, state, finishedAt, expiresAt, keepCount, field, value = unpack(ARGV)
local key = jobKey(id)
local member = heldMember(id, token)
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
    local oldKey = jobKey(idOf(old))
    if redis.call('HGET', oldKey, 'member') == old then
      redis.call('DEL', oldKey)
    end
    leave(state, old)
  end
end

local keepMs = tonumber(expiresAt) - tonumber(finishedAt)
if keepMs <= 0 then
  leave('active', member)
  redis.call('DEL', key)
  return 1
end

move(member, 'active', state, expiresAt)
redis.call('ZADD', base .. 'finished:' .. state, finishedAt, member)
redis.call('HDEL', key, 'token')
redis.call('HSET', key, 'finishedAt', finishedAt, 'expiresAt', expiresAt, field, value)
redis.call('PEXPIRE', key, string.format('%.0f', keepMs + CLOCK_SKEW_MS))
if keepCount ~= '' and pruneExpired(state, finishedAt) < BATCH then
  keepNewest(tonumber(keepCount))
end
return 1
