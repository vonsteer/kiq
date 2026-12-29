local id, now = unpack(ARGV)
local key = jobKey(id)
if isExpired(key, now) then
  return {}
end
return redis.call('HGETALL', key)
