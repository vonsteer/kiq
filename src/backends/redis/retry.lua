local id, token, runAt, message = unpack(ARGV)
local member = heldMember(id, token)
if not member then
  return 0
end
local key = jobKey(id)
local nextMember = pad(runAt) .. ':' .. withoutRunAt(member)
leave('active', member)
redis.call('HDEL', key, 'token')
redis.call('HSET', key, 'state', 'delayed', 'member', nextMember, 'runAt', runAt, 'error', message)
enter('delayed', nextMember, runAt)
return 1
