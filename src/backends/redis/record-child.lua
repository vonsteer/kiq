local id, child, result = unpack(ARGV)
local children = childrenKey(id)
if redis.call('HGET', children, child) == '' then
  redis.call('HSET', children, child, result)
  redis.call('HINCRBY', jobKey(id), 'waitsFor', -1)
end
return 1
