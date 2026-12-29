local id, token, leaseUntil = unpack(ARGV)
local member = heldMember(id, token)
if not member then
  return 0
end
redis.call('ZADD', base .. 'active', leaseUntil, member)
return 1
