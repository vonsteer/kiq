local key = jobKey(ARGV[1])
local job = redis.call('HMGET', key, 'state', 'member')
local state, member = job[1], job[2]
if state ~= 'waiting' and state ~= 'delayed' then
  return 0
end
releaseDedupe({ id = ARGV[1], beforeItEnds = true })
leave(state, member)
redis.call('DEL', key)
return 1
