local id, token, field, value = unpack(ARGV)
if not heldMember(id, token) then
  return 0
end
redis.call('HSET', jobKey(id), field, value)
return 1
