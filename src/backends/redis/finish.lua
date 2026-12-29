local id, token, state, finishedAt, expiresAt, field, value = unpack(ARGV)
local key = jobKey(id)
local member = heldMember(id, token)
if not member then
  return 0
end

local keepMs = tonumber(expiresAt) - tonumber(finishedAt)
if keepMs <= 0 then
  leave('active', member)
  redis.call('DEL', key)
  return 1
end

move(member, 'active', state, expiresAt)
redis.call('HDEL', key, 'token')
redis.call('HSET', key, 'finishedAt', finishedAt, 'expiresAt', expiresAt, field, value)
redis.call('PEXPIRE', key, string.format('%.0f', keepMs + CLOCK_SKEW_MS))
return 1
