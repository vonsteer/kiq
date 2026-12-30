local id, token, channel = unpack(ARGV)
local member = heldMember(id, token)
if not member then
  return 0
end
move(member, 'active', 'waiting', priorityOf(member))
redis.call('HDEL', jobKey(id), 'token')
redis.call('HINCRBY', jobKey(id), 'attemptsMade', -1)
wake(channel)
return 1
